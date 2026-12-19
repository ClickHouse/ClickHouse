SET enable_time_series_aggregate_functions = 1;

-- Tests the aggregate function `timeSeriesAvg`: the mean of values, which stays finite when the sum of the values
-- does not fit into `Float64`. The value 9.988465674311579e+307 is more than half of the largest `Float64`, so the
-- sum of two such values overflows, while their mean does not.

SELECT '-- plain';
SELECT timeSeriesAvg(value) FROM (SELECT arrayJoin([8., 10., 12.]) AS value);

-- The SQL function `avg` divides the sum by the count, so it returns `inf` for the same values.
SELECT '-- overflow';
SELECT timeSeriesAvg(value), avg(value)
FROM (SELECT arrayJoin([9.988465674311579e+307, 9.988465674311579e+307, 9.988465674311579e+307, 9.988465674311579e+307]) AS value);

SELECT '-- negative overflow';
SELECT timeSeriesAvg(value), avg(value)
FROM (SELECT arrayJoin([-9.988465674311579e+307, -9.988465674311579e+307, -9.988465674311579e+307, -9.988465674311579e+307]) AS value);

-- The values fit into a sum, but only without the rounding errors it has collected: the sum stays at the largest
-- number and the two small values are kept beside it. The mean is still a normal number.
SELECT '-- sum at the limit';
SELECT timeSeriesAvg(value), avg(value)
FROM (SELECT arrayJoin([1.7976931348623157e308, 9e291, 9e291]) AS value);

-- The mean is the largest number, and the rounding errors collected with it would push it over the limit.
SELECT '-- mean at the limit';
SELECT timeSeriesAvg(1.7976931348623157e308), timeSeriesAvg(-1.7976931348623157e308) FROM numbers(110);

-- The rounding errors collected with the mean are needed for the last digit.
SELECT '-- rounding errors of the mean';
SELECT timeSeriesAvg(value)
FROM (SELECT arrayJoin([1.7976931348623157e308, 1.7976931348623157e308, 1.7976931348623157e308, -1.7976931348623157e308]) AS value);

-- The same 40 values are collected in 2, 3, 4, 5 and 7 partial states: the mean does not depend on the grouping.
SELECT '-- grouping';
SELECT uniqExact(mean), any(mean)
FROM
(
    SELECT groups, timeSeriesAvgMerge(state) AS mean
    FROM
    (
        SELECT groups, number % groups AS group_number, timeSeriesAvgState(value) AS state
        FROM
        (
            SELECT arrayJoin([2, 3, 4, 5, 7]) AS groups, number, sipHash64(number) % 2000001 / 1. - 1e6 + 0.1 AS value
            FROM numbers(40)
        )
        GROUP BY groups, group_number
    )
    GROUP BY groups
);

-- The sum of the two negative values overflows before the positive values are added.
SELECT '-- mixed signs';
SELECT timeSeriesAvg(value)
FROM (SELECT arrayJoin([-9.988465674311579e+307, -9.988465674311579e+307, 9.988465674311579e+307, 9.988465674311579e+307]) AS value);

-- An infinite value gives an infinite mean, two infinite values of different signs give NaN, and so does a NaN value.
SELECT '-- not finite';
SELECT values, timeSeriesAvgArray(values)
FROM (SELECT arrayJoin([[inf, 1.], [1., inf], [-inf, 1.], [inf, -inf], [nan, 1.]]) AS values)
GROUP BY values
ORDER BY toString(values);

SELECT '-- no rows';
SELECT timeSeriesAvg(value), avg(value) FROM (SELECT 1. AS value WHERE 0);

-- 0.1 and 0.2 are not exact in `Float32`, so the result shows that the values are widened and not rounded.
SELECT '-- Float32 values';
SELECT timeSeriesAvg(value) AS mean, toTypeName(mean) FROM (SELECT arrayJoin([0.1, 0.2]::Array(Float32)) AS value);

-- A group whose sum overflows does not affect the other groups.
SELECT '-- several groups';
SELECT name, timeSeriesAvg(value)
FROM
(
    SELECT arrayJoin([
        ('ten', 8.), ('ten', 10.), ('ten', 12.),
        ('big', 9.988465674311579e+307), ('big', 9.988465674311579e+307),
        ('-big', -9.988465674311579e+307), ('-big', -9.988465674311579e+307), ('-big', -9.988465674311579e+307),
        ('bigzero', -9.988465674311579e+307), ('bigzero', 9.988465674311579e+307)]) AS row,
        row.1 AS name, row.2 AS value
)
GROUP BY name
ORDER BY name;

-- The form used for the PromQL aggregation `avg`: one mean per position of the arrays.
SELECT '-- ForEach';
SELECT timeSeriesAvgForEach(values)
FROM (SELECT arrayJoin([[8., 9.988465674311579e+307], [10., 9.988465674311579e+307], [12., 9.988465674311579e+307]]) AS values);

-- PromQL passes arrays with a NULL where a series has no value. A NULL is skipped, and a position with only NULLs
-- gives NULL, like with `avgForEach`. The first position has two values whose sum overflows.
SELECT '-- ForEach with NULLs';
SELECT timeSeriesAvgForEach(values) AS means, toTypeName(means)
FROM
(
    SELECT arrayJoin([
        [9.988465674311579e+307, 8., NULL],
        [9.988465674311579e+307, NULL, NULL],
        [NULL, 12., NULL]]) AS values
);

-- Each group gives a state, and the states are combined. The four cases: two sums that fit together, two sums
-- that overflow together, two means, and a mean with a sum. Then two means and a mean with a sum again, with a
-- different number of values in each state, so that the result depends on the weights.
SELECT '-- combined states';
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM (SELECT arrayJoin([(1, 8.), (1, 10.), (2, 12.)]) AS row, row.1 AS part, row.2 AS value)
    GROUP BY part
);
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM (SELECT arrayJoin([(1, 9.988465674311579e+307), (2, 9.988465674311579e+307)]) AS row, row.1 AS part, row.2 AS value)
    GROUP BY part
);
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM
    (
        SELECT arrayJoin([
            (1, -9.988465674311579e+307), (1, -9.988465674311579e+307),
            (2, 9.988465674311579e+307), (2, 9.988465674311579e+307)]) AS row,
            row.1 AS part, row.2 AS value
    )
    GROUP BY part
);
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM (SELECT arrayJoin([(1, 9.988465674311579e+307), (1, 9.988465674311579e+307), (2, 8.), (2, 12.)]) AS row, row.1 AS part, row.2 AS value)
    GROUP BY part
);
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM
    (
        SELECT arrayJoin([
            (1, 9.988465674311579e+307), (1, 9.988465674311579e+307),
            (2, -9.988465674311579e+307), (2, -9.988465674311579e+307),
            (2, -9.988465674311579e+307), (2, -9.988465674311579e+307)]) AS row,
            row.1 AS part, row.2 AS value
    )
    GROUP BY part
);
SELECT timeSeriesAvgMerge(state)
FROM
(
    SELECT timeSeriesAvgState(value) AS state
    FROM
    (
        SELECT arrayJoin([
            (1, 9.988465674311579e+307), (1, 9.988465674311579e+307), (1, 9.988465674311579e+307),
            (2, 8.)]) AS row,
            row.1 AS part, row.2 AS value
    )
    GROUP BY part
);

-- A state is written to bytes and read back, once while it holds a sum and once while it holds a mean.
SELECT '-- stored state';
SELECT finalizeAggregation(CAST(unhex(hex(timeSeriesAvgState(value))), 'AggregateFunction(timeSeriesAvg, Float64)'))
FROM (SELECT arrayJoin([8., 10., 12.]) AS value);
SELECT finalizeAggregation(CAST(unhex(hex(timeSeriesAvgState(value))), 'AggregateFunction(timeSeriesAvg, Float64)'))
FROM (SELECT arrayJoin([9.988465674311579e+307, 9.988465674311579e+307, 9.988465674311579e+307]) AS value);

-- A stored state is two bytes of the format version, then the sum, its compensation and the count of the values with
-- eight bytes each, then one byte that tells a sum (0) from a mean (1). The first state is the one of 8, 10, 12.
SELECT '-- stored state that is refused';
SELECT hex(timeSeriesAvgState(value)) FROM (SELECT arrayJoin([8., 10., 12.]) AS value);
SELECT finalizeAggregation(CAST(unhex('01000000000000003E400000000000000000030000000000000000'), 'AggregateFunction(timeSeriesAvg, Float64)'));
-- Another format version.
SELECT finalizeAggregation(CAST(unhex('02000000000000003E400000000000000000030000000000000000'), 'AggregateFunction(timeSeriesAvg, Float64)')); -- { serverError INCORRECT_DATA }
-- Neither a sum nor a mean.
SELECT finalizeAggregation(CAST(unhex('01000000000000003E400000000000000000030000000000000007'), 'AggregateFunction(timeSeriesAvg, Float64)')); -- { serverError INCORRECT_DATA }
-- A mean of no values.
SELECT finalizeAggregation(CAST(unhex('01000000000000003E400000000000000000000000000000000001'), 'AggregateFunction(timeSeriesAvg, Float64)')); -- { serverError INCORRECT_DATA }

SELECT '-- wrong calls';
-- Exactly one argument.
SELECT timeSeriesAvg(1., 2.); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- The argument is a floating-point number.
SELECT timeSeriesAvg('a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- There are no parameters.
SELECT timeSeriesAvg(1)(1.); -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }

-- The function is enabled by its own setting or by the setting of the `TimeSeries` table engine, like the other
-- time series aggregate functions: a PromQL query needs only the second one.
SELECT '-- table setting only';
SET enable_time_series_aggregate_functions = 0;
SET enable_time_series_table = 1;
SELECT timeSeriesAvg(value) FROM (SELECT arrayJoin([8., 10., 12.]) AS value);

SELECT '-- settings off';
SET enable_time_series_table = 0;
SELECT timeSeriesAvg(1.); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
