-- Tests the window of the timeSeries*ToGrid functions whose summaries cannot be subtracted: the sum, the maximum,
-- the minimum, the integral and the variance. The sum, the integral and the variance get the value of a window from
-- `AggregateFunctionTimeseriesSlidingSum`, which adds up a window of a few buckets again at every grid point and
-- keeps a larger window in two stacks; the strategy can change from one grid point to another.
-- The maximum and the minimum keep a queue of the buckets which can still hold the result.
-- The cases differ in the number of buckets per window and in how the buckets enter and leave the window.
--
-- The parameters are the start, the end and the step of the grid, and the window, all in seconds.
-- The window of a grid point is open on the left and closed on the right: the window of 20 seconds at 30 is (10, 30].
-- All the values are integers, so the results are exact. The expected arrays were calculated outside of ClickHouse:
-- for every grid point the samples of its window were taken from the whole series and aggregated from scratch.

SET enable_time_series_aggregate_functions = 1;

CREATE TABLE ts_sliding_sum (series String, timestamp UInt32, value Float64) ENGINE = MergeTree ORDER BY (series, timestamp);

-- A sample every 5 seconds over [0, 395].
INSERT INTO ts_sliding_sum SELECT 'dense', number * 5, (number * 37 + 11) % 41 FROM numbers(80);

-- Three groups of samples: [0, 40], [150, 190] and [330, 345]. The gaps between them are 110 and 140 seconds.
INSERT INTO ts_sliding_sum SELECT 'gaps', number * 5, (number * 29 + 7) % 31 FROM numbers(80)
WHERE number < 9 OR (number >= 30 AND number < 39) OR (number >= 66 AND number < 70);

-- Samples only in [120, 200], which is a part of every grid below.
INSERT INTO ts_sliding_sum SELECT 'partial', number * 5, (number * 17 + 5) % 19 FROM numbers(80)
WHERE number >= 24 AND number <= 40;

-- A sample every 30 seconds over [0, 390].
INSERT INTO ts_sliding_sum SELECT 'slow', number * 30, (number * 13 + 3) % 17 FROM numbers(14);

-- The columns of every result: the sum, the maximum, the minimum and the integral with the trapezoidal strategy.

SELECT '-- one bucket per window';
SELECT series,
    timeSeriesSumToGrid(0, 400, 10, 10)(timestamp, value),
    timeSeriesMaxToGrid(0, 400, 10, 10)(timestamp, value),
    timeSeriesMinToGrid(0, 400, 10, 10)(timestamp, value),
    timeSeriesIntegralToGrid(0, 400, 10, 10)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

SELECT '-- two buckets per window';
SELECT series,
    timeSeriesSumToGrid(0, 400, 10, 20)(timestamp, value),
    timeSeriesMaxToGrid(0, 400, 10, 20)(timestamp, value),
    timeSeriesMinToGrid(0, 400, 10, 20)(timestamp, value),
    timeSeriesIntegralToGrid(0, 400, 10, 20)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

SELECT '-- three buckets per window';
SELECT series,
    timeSeriesSumToGrid(0, 400, 10, 30)(timestamp, value),
    timeSeriesMaxToGrid(0, 400, 10, 30)(timestamp, value),
    timeSeriesMinToGrid(0, 400, 10, 30)(timestamp, value),
    timeSeriesIntegralToGrid(0, 400, 10, 30)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

SELECT '-- four buckets per window';
SELECT series,
    timeSeriesSumToGrid(0, 400, 10, 40)(timestamp, value),
    timeSeriesMaxToGrid(0, 400, 10, 40)(timestamp, value),
    timeSeriesMinToGrid(0, 400, 10, 40)(timestamp, value),
    timeSeriesIntegralToGrid(0, 400, 10, 40)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

SELECT '-- thirty buckets per window';
SELECT series,
    timeSeriesSumToGrid(0, 400, 10, 300)(timestamp, value),
    timeSeriesMaxToGrid(0, 400, 10, 300)(timestamp, value),
    timeSeriesMinToGrid(0, 400, 10, 300)(timestamp, value),
    timeSeriesIntegralToGrid(0, 400, 10, 300)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

-- The series have a sample every 5 or every 30 seconds, so with a step of 2 seconds most buckets have no samples.
-- The window of 7 seconds splits every step into two buckets.
SELECT '-- step is smaller than the sample interval, window is not a multiple of step';
SELECT series,
    timeSeriesSumToGrid(100, 260, 2, 7)(timestamp, value),
    timeSeriesMaxToGrid(100, 260, 2, 7)(timestamp, value),
    timeSeriesMinToGrid(100, 260, 2, 7)(timestamp, value),
    timeSeriesIntegralToGrid(100, 260, 2, 7)(timestamp, value, 2)
FROM ts_sliding_sum GROUP BY series ORDER BY series;

-- The rows of every series are split into three groups, every group is aggregated to a state, and the states are merged.
-- The results are the same as without the states.
SELECT '-- merged states, thirty buckets per window';
SELECT series,
    timeSeriesSumToGridMerge(0, 400, 10, 300)(sum_state),
    timeSeriesMaxToGridMerge(0, 400, 10, 300)(max_state),
    timeSeriesMinToGridMerge(0, 400, 10, 300)(min_state),
    timeSeriesIntegralToGridMerge(0, 400, 10, 300)(integral_state)
FROM
(
    SELECT series,
        timeSeriesSumToGridState(0, 400, 10, 300)(timestamp, value) AS sum_state,
        timeSeriesMaxToGridState(0, 400, 10, 300)(timestamp, value) AS max_state,
        timeSeriesMinToGridState(0, 400, 10, 300)(timestamp, value) AS min_state,
        timeSeriesIntegralToGridState(0, 400, 10, 300)(timestamp, value, 2) AS integral_state
    FROM ts_sliding_sum GROUP BY series, timestamp % 3
)
GROUP BY series ORDER BY series;

-- The variance is not exact, so it is compared with `varPop` over the samples of each window, with a tolerance.
-- A window without samples gives NULL on both sides.
SELECT '-- variance matches varPop over the samples of each window';
SELECT series,
    arrayAll(
        (sliding, expected) -> ifNull(abs(sliding - expected) < 1e-6, sliding IS NULL AND expected IS NULL),
        timeSeriesStdvarToGrid(0, 400, 10, 30)(timestamp, value),
        arrayMap(
            grid_point -> arrayReduce('varPopOrNull',
                arrayMap(sample -> sample.2,
                    arrayFilter(sample -> sample.1 > grid_point - 30 AND sample.1 <= grid_point, groupArray((timestamp, value))))),
            range(0, 401, 10)))
FROM ts_sliding_sum GROUP BY series ORDER BY series;

SELECT series,
    arrayAll(
        (sliding, expected) -> ifNull(abs(sliding - expected) < 1e-6, sliding IS NULL AND expected IS NULL),
        timeSeriesStdvarToGrid(0, 400, 10, 300)(timestamp, value),
        arrayMap(
            grid_point -> arrayReduce('varPopOrNull',
                arrayMap(sample -> sample.2,
                    arrayFilter(sample -> sample.1 > grid_point - 300 AND sample.1 <= grid_point, groupArray((timestamp, value))))),
            range(0, 401, 10)))
FROM ts_sliding_sum GROUP BY series ORDER BY series;

DROP TABLE ts_sliding_sum;
