SET enable_time_series_aggregate_functions = 1;

-- Tests the aggregate function `timeSeriesQuantile`: the quantile of the values at a level between 0 and 1, counted
-- like the PromQL aggregation `quantile` counts it. A NaN value is kept and sorts before every number, and a level
-- that points between two values gives a weighted mix of them.

-- The level 0.2 points at the position 0.4 of the sorted values 0, 1, 4, so the result is 0.4 of the way from 0 to 1.
SELECT '-- plain';
SELECT level, timeSeriesQuantile(value, level)
FROM (SELECT arrayJoin([0, 0.2, 0.5, 0.8, 1]) AS level, arrayJoin([0., 1., 4.]) AS value)
GROUP BY level
ORDER BY level;

-- The sorted values are NaN, 0, 1. The levels 0 and 0.2 point at the NaN or between the NaN and 0, which is NaN.
-- The level 0.8 points between 0 and 1. The SQL function `quantileExactInclusive` skips the NaN and returns 0.8 there.
SELECT '-- NaN value';
SELECT level, timeSeriesQuantile(value, level)
FROM (SELECT arrayJoin([0, 0.2, 0.5, 0.8, 1]) AS level, arrayJoin([0., 1., nan]) AS value)
GROUP BY level
ORDER BY level;

-- Between two NaN values there is only NaN.
SELECT '-- only NaN values';
SELECT timeSeriesQuantile(value, 0.5) FROM (SELECT arrayJoin([nan, nan]) AS value);

-- Without rows there is no quantile and no level: the result is NaN, also for a level out of range.
SELECT '-- no rows';
SELECT timeSeriesQuantile(value, 0.5), timeSeriesQuantile(value, 2) FROM (SELECT number::Float64 AS value FROM numbers(0));

-- A level below 0 gives -Inf, a level above 1 gives +Inf and a NaN level gives NaN, whatever the values are.
-- A NaN level in every row is the same level in every row.
SELECT '-- level out of range';
SELECT level, timeSeriesQuantile(value, level)
FROM (SELECT arrayJoin([-1, 2, nan]) AS level, arrayJoin([0., 1., 4.]) AS value)
GROUP BY level
ORDER BY level;

-- A level that points at a value exactly returns that value, also next to an infinite value: a weighted sum of the
-- two would be `inf * 0`, which is NaN. Between two infinite values of different signs the result is NaN.
SELECT '-- infinite values';
SELECT name, timeSeriesQuantile(value, 0.5)
FROM
(
    SELECT arrayJoin([
        ('finite before +Inf', 1.), ('finite before +Inf', 2.), ('finite before +Inf', inf),
        ('finite after -Inf', -inf), ('finite after -Inf', 2.), ('finite after -Inf', 3.),
        ('positive infinity', 1.), ('positive infinity', inf),
        ('negative infinity', -inf),
        ('mixed infinities', -inf), ('mixed infinities', inf)]) AS row,
        row.1 AS name, row.2 AS value
)
GROUP BY name
ORDER BY name;

-- Between two values the result is `lower * (1 - weight) + upper * weight`, like in Prometheus.
-- The form `lower + weight * (upper - lower)` would overflow to +Inf between the two limits, and give NaN
-- (`inf - inf`) between the two infinite values. The SQL function `quantileExactInclusive` returns these.
SELECT '-- weighted mix at the limits';
SELECT timeSeriesQuantile(value, 0.5) FROM (SELECT arrayJoin([-1.7e308, 1.7e308]) AS value);
SELECT timeSeriesQuantile(value, 0.75) FROM (SELECT arrayJoin([1., inf, inf]) AS value);

-- Between two identical values the result is the value itself, like in Prometheus since 3.17.0.
-- The weighted form would give 3.0000000000000004, 0.09999999999999999 and 0.
SELECT '-- identical neighbours';
SELECT timeSeriesQuantile(value, 0.2) FROM (SELECT arrayJoin([3., 3.]) AS value);
SELECT timeSeriesQuantile(value, 0.3) FROM (SELECT arrayJoin([0.1, 0.1]) AS value);
SELECT timeSeriesQuantile(value, 0.5) FROM (SELECT arrayJoin([5e-324, 5e-324]) AS value);

-- The same 40 values, six of them NaN, are collected in 2, 3, 4, 5 and 7 partial states: the quantile does not depend
-- on the grouping or on the order of the values. With 7 states, one of them holds only NaN values.
SELECT '-- grouping';
SELECT uniqExact(quantile), any(quantile)
FROM
(
    SELECT groups, timeSeriesQuantileMerge(state) AS quantile
    FROM
    (
        SELECT groups, number % groups AS group_number, timeSeriesQuantileState(value, 0.3) AS state
        FROM
        (
            SELECT arrayJoin([2, 3, 4, 5, 7]) AS groups, number,
                if(number % 7 = 0, nan, sipHash64(number) % 2000001 / 1. - 1e6 + 0.1) AS value
            FROM numbers(40)
        )
        GROUP BY groups, group_number
    )
    GROUP BY groups
);

-- 0.1 and 0.2 are not exact in `Float32`, so the result shows that the values are widened and not rounded.
SELECT '-- Float32 values';
SELECT timeSeriesQuantile(value, 0.5) AS quantile, toTypeName(quantile) FROM (SELECT arrayJoin([0.1, 0.2]::Array(Float32)) AS value);

-- The level can be any number, not only a floating-point one.
SELECT '-- integer level';
SELECT timeSeriesQuantile(value, 1), timeSeriesQuantile(value, 0::Int64), timeSeriesQuantile(value, 0.5::Float32)
FROM (SELECT arrayJoin([0., 1., 4.]) AS value);

-- The form used for the PromQL aggregation `quantile`: one quantile per position of the arrays, each with the level
-- of its position. Every row has the values 0, 1 or NaN at all three positions.
SELECT '-- ForEach';
SELECT timeSeriesQuantileForEach(values, [0, 1, 0.5])
FROM (SELECT arrayJoin([[0., 0., 0.], [1., 1., 1.], [nan, nan, nan]]) AS values);

-- PromQL passes arrays with a NULL where a series has no value. A NULL is skipped: it is not a NaN and not a 0.
-- A position with only NULLs gives NULL.
SELECT '-- ForEach with NULLs';
SELECT timeSeriesQuantileForEach(values, [-1, 2, nan, 0.5, 0.5]) AS quantiles, toTypeName(quantiles)
FROM
(
    SELECT arrayJoin([
        [NULL, NULL, 3, 4, NULL],
        [nan, nan, nan, nan, NULL],
        [5, 6, 7, 8, NULL]]) AS values
);

-- A state is written to bytes and read back, with its values, the NaN among them, and its level.
SELECT '-- stored state';
SELECT finalizeAggregation(CAST(unhex(hex(timeSeriesQuantileState(value, 0.8))), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)'))
FROM (SELECT arrayJoin([0., 1., nan]) AS value);

-- A stored state is two bytes of the format version, one byte that tells whether there is a level, the level, the
-- count of the values and the values, with eight bytes each. The first state is the one of 0 and 3 at the level 0.5.
SELECT '-- stored state that is refused';
SELECT hex(timeSeriesQuantileState(value, 0.5)) FROM (SELECT arrayJoin([0., 3.]) AS value);
SELECT finalizeAggregation(CAST(unhex('010001000000000000E03F020000000000000000000000000000000000000000000840'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)'));
-- Another format version.
SELECT finalizeAggregation(CAST(unhex('020001000000000000E03F020000000000000000000000000000000000000000000840'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError INCORRECT_DATA }
-- Neither with a level nor without one.
SELECT finalizeAggregation(CAST(unhex('010007000000000000E03F020000000000000000000000000000000000000000000840'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError INCORRECT_DATA }
-- Values without a level.
SELECT finalizeAggregation(CAST(unhex('010000000000000000E03F020000000000000000000000000000000000000000000840'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError INCORRECT_DATA }
-- A level without values.
SELECT finalizeAggregation(CAST(unhex('010001000000000000E03F0000000000000000'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError INCORRECT_DATA }
-- More values than a state can have.
SELECT finalizeAggregation(CAST(unhex('010001000000000000E03F01CA9A3B00000000'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError TOO_LARGE_ARRAY_SIZE }
-- Fewer values than the count says.
SELECT finalizeAggregation(CAST(unhex('010001000000000000E03F00CA9A3B000000000000000000000000'), 'AggregateFunction(timeSeriesQuantile, Float64, Float64)')); -- { serverError CANNOT_READ_ALL_DATA }

-- One result has one level: there is no quantile of values that come with different levels.
SELECT '-- different levels';
SELECT timeSeriesQuantile(value, level)
FROM (SELECT arrayJoin([(0., 0.2), (1., 0.8)]) AS row, row.1 AS value, row.2 AS level); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesQuantileMerge(state)
FROM
(
    SELECT timeSeriesQuantileState(value, level) AS state
    FROM (SELECT arrayJoin([(0., 0.2), (1., 0.8)]) AS row, row.1 AS value, row.2 AS level)
    GROUP BY level
); -- { serverError BAD_ARGUMENTS }

SELECT '-- wrong calls';
-- Exactly two arguments.
SELECT timeSeriesQuantile(1.); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- The value is a floating-point number.
SELECT timeSeriesQuantile('a', 0.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The level is a number, not a string.
SELECT timeSeriesQuantile(1., 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The level is an argument, not a parameter.
SELECT timeSeriesQuantile(0.5)(1., 0.5); -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }

-- The function is enabled by its own setting or by the setting of the `TimeSeries` table engine, like the other
-- time series aggregate functions: a PromQL query needs only the second one.
SELECT '-- table setting only';
SET enable_time_series_aggregate_functions = 0;
SET enable_time_series_table = 1;
SELECT timeSeriesQuantile(value, 0.8) FROM (SELECT arrayJoin([0., 1., nan]) AS value);

SELECT '-- settings off';
SET enable_time_series_table = 0;
SELECT timeSeriesQuantile(1., 0.5); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
