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
-- that overflow together, two means, and a mean with a sum.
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

-- A state is written to bytes and read back, once while it holds a sum and once while it holds a mean.
SELECT '-- stored state';
SELECT finalizeAggregation(CAST(unhex(hex(timeSeriesAvgState(value))), 'AggregateFunction(timeSeriesAvg, Float64)'))
FROM (SELECT arrayJoin([8., 10., 12.]) AS value);
SELECT finalizeAggregation(CAST(unhex(hex(timeSeriesAvgState(value))), 'AggregateFunction(timeSeriesAvg, Float64)'))
FROM (SELECT arrayJoin([9.988465674311579e+307, 9.988465674311579e+307, 9.988465674311579e+307]) AS value);

SELECT '-- wrong calls';
-- Exactly one argument.
SELECT timeSeriesAvg(1., 2.); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
-- The argument is a floating-point number.
SELECT timeSeriesAvg('a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- There are no parameters.
SELECT timeSeriesAvg(1)(1.); -- { serverError AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS }

-- The function is behind the setting, like the other time series aggregate functions.
SELECT '-- setting off';
SET enable_time_series_aggregate_functions = 0;
SELECT timeSeriesAvg(1.); -- { serverError UNKNOWN_AGGREGATE_FUNCTION }
