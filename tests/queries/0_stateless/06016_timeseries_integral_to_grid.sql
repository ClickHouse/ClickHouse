-- Tests the aggregate function `timeSeriesIntegralToGrid`: the area under a series over a window, in value x seconds,
-- for every point of a grid. Where PromQL can express the case, the expected values are the results of the PromQL
-- function `integral` in Prometheus 3.16.0. A strategy per grid point, merged and stored states, samples as an array
-- of pairs and nanosecond timestamps exist only here.
--
-- The parameters are the start, the end and the step of the grid, and the window, all in seconds.
-- A grid with one point has the same start and end, and a step of 0.
-- The window of a grid point is open on the left and closed on the right: the window of 20 seconds at 30 is (10, 30].
-- The area is the sum over the intervals between neighbouring samples of the height of the interval times
-- the seconds between them. An interval is counted only when both of its samples are in the window.
-- The last argument is the strategy, which gives the height: 0 is the value of the left sample, 1 is the value
-- of the right sample, 2 is the average of the two, the trapezoidal strategy. PromQL uses 2 when the query gives
-- no strategy.

SET enable_time_series_aggregate_functions = 1;

-- A sample every 5 seconds.
CREATE TABLE ts_raw_data(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_raw_data SELECT arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 0), (5, 2), (10, 4), (15, 4), (20, 2), (25, 0), (30, 2), (35, 6)]);

-- The step is twice the distance between samples. The windows at 20 and 30 share the samples at 15 and 20.
SELECT '-- several samples in a bucket';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value, 2) FROM ts_raw_data;

-- The windows are (-5, 20] and (5, 30]. The end of the grid is not on a step, so the last grid point is 30.
SELECT '-- window is not a multiple of step';
SELECT timeSeriesIntegralToGrid(20, 35, 10, 25)(timestamp, value, 2) FROM ts_raw_data;

-- The window is (10, 35]: the sample at 10 is on the open side and is not used.
SELECT '-- one grid point';
SELECT timeSeriesIntegralToGrid(35, 35, 0, 25)(timestamp, value, 2) FROM ts_raw_data;

-- One sample has no interval: the area is 0, not NULL.
SELECT '-- one sample in the window';
SELECT timeSeriesIntegralToGrid(20, 20, 0, 5)(timestamp, value, 2) FROM ts_raw_data;

-- The samples at 10 and 60 are 50 seconds apart.
CREATE TABLE ts_with_gap(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_with_gap SELECT arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 1), (10, 2), (60, 3), (70, 4)]);

-- At 30 and at 60 the window has one sample, so the area is 0: the interval between the samples at 10 and 60
-- is not counted at 60, because the sample at 10 is out of the window.
-- At 40 and at 50 the window has no samples, so there is no value: the sample at 10 is on the open side at 40.
SELECT '-- a gap longer than the window';
SELECT timeSeriesIntegralToGrid(20, 70, 10, 30)(timestamp, value, 2) FROM ts_with_gap;

-- All the windows hold the samples at 10 and 60, with four empty buckets between them, so the interval between them
-- is counted in full: 2.5 x 50. The sample at 70 enters at 70.
SELECT '-- a gap inside the window';
SELECT timeSeriesIntegralToGrid(60, 80, 10, 100)(timestamp, value, 2) FROM ts_with_gap;

-- The windows are (3, 10], (13, 20] and (23, 30]. The samples between two windows are not used,
-- and no interval connects the samples of two windows.
SELECT '-- step is longer than the window';
SELECT timeSeriesIntegralToGrid(10, 30, 10, 7)(timestamp, value, 2) FROM ts_raw_data;

-- Prometheus returns no series for this one; here every grid point is empty.
SELECT '-- no samples at all';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value, 2) FROM ts_raw_data WHERE 0;

-- The same samples as in `ts_raw_data`, with one more sample at 10. Of two samples with the same timestamp the larger is used.
CREATE TABLE ts_same_timestamp(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_same_timestamp SELECT timestamp, value FROM ts_raw_data;
INSERT INTO ts_same_timestamp VALUES (10, 1);

SELECT '-- two samples with the same timestamp';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value, 2) FROM ts_same_timestamp;

-- Every group of rows is aggregated to a state, and the states are merged.
SELECT '-- merged states';
SELECT timeSeriesIntegralToGridMerge(20, 30, 10, 20)(state)
FROM (SELECT timeSeriesIntegralToGridState(20, 30, 10, 20)(timestamp, value, 2) AS state FROM ts_raw_data GROUP BY timestamp % 3);

CREATE TABLE ts_two_series(series String, timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY (series, timestamp);

INSERT INTO ts_two_series SELECT 'a', timestamp, value FROM ts_raw_data;
INSERT INTO ts_two_series SELECT 'b', arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 10), (5, 10), (10, 10), (15, 0), (20, 0), (25, 5), (30, 5), (35, 5)]);

SELECT '-- several series';
SELECT series, timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value, 2) FROM ts_two_series GROUP BY series ORDER BY series;

-- The timestamps are 0, 0.5 and 1.5 seconds. The windows are (-8, 2] and (0, 1.5].
SELECT '-- timestamps with milliseconds';
WITH arrayMap(x -> toDateTime64(x, 3, 'UTC'), [0, 0.5, 1.5]) AS timestamps, [2, 4, 6]::Array(Float64) AS values
SELECT
    timeSeriesIntegralToGrid(2, 2, 0, 10)(timestamps, values, 2),
    timeSeriesIntegralToGrid(1.5, 1.5, 0, 1.5)(timestamps, values, 2);

-- A NaN counts as 0, so the samples next to it still give an area.
SELECT '-- NaN';
SELECT
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [2, nan, 4], 2),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [nan, nan, nan], 2);

-- Infinities of both signs in one window give NaN.
SELECT '-- infinity';
SELECT
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [1, inf, 1], 2),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [inf, -inf, 1], 2);

-- The sum of two neighbouring values is larger than the largest Float64 number, their average is not.
SELECT '-- values near the Float64 limit';
SELECT
    timeSeriesIntegralToGrid(1, 1, 0, 10)([0, 1, 2]::Array(UInt32), [1.5e308, 1.5e308, -1.5e308], 2),
    timeSeriesIntegralToGrid(2, 2, 0, 10)([0, 1, 2]::Array(UInt32), [1.5e308, 1.5e308, -1.5e308], 2);

-- Two finite values of opposite signs, 10 seconds apart. The left and the right area overflow, one to each infinity.
-- The trapezoidal area is 0, because the two values are averaged before the multiplication by the seconds:
-- it is not the average of the other two areas, which would be NaN.
SELECT '-- areas that overflow, average that does not';
SELECT
    timeSeriesIntegralToGrid(10, 10, 0, 20)([0, 10]::Array(UInt32), [1e308, -1e308], 0),
    timeSeriesIntegralToGrid(10, 10, 0, 20)([0, 10]::Array(UInt32), [1e308, -1e308], 1),
    timeSeriesIntegralToGrid(10, 10, 0, 20)([0, 10]::Array(UInt32), [1e308, -1e308], 2);

-- Timestamps of today in nanoseconds are too large for a floating-point number: the samples are 3 and 6 nanoseconds
-- apart, and the areas are 1.5 * 3e-9 and 3 * 6e-9.
SELECT '-- nanosecond timestamps';
SELECT timeSeriesIntegralToGrid(1700000001, 1700000001, 0, 5)(
    ['2023-11-14 22:13:20.000000001', '2023-11-14 22:13:20.000000004', '2023-11-14 22:13:20.000000010']::Array(DateTime64(9, 'UTC')),
    [1., 2., 4.], 2);

-- The large values cancel out and the small ones remain. The data is `metricbignum 0 1 1e100 1 -1e100 1 0`,
-- loaded every 10 seconds, from the Prometheus test file `promqltest/testdata/functions.test`.
SELECT '-- small values next to large ones';
SELECT timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20, 30, 40, 50, 60]::Array(UInt32), [0, 1, 1e100, 1, -1e100, 1, 0], 2);

-- The same samples with a window of 24 buckets, which is kept in two stacks: the small values must survive there too.
-- A plain sum gives 5 at every point.
SELECT '-- small values next to large ones, long window';
SELECT timeSeriesIntegralToGrid(60, 80, 5, 120)([0, 10, 20, 30, 40, 50, 60]::Array(UInt32), [0, 1, 1e100, 1, -1e100, 1, 0], 2);

-- A sample before 1970 has a negative timestamp, and the interval to a sample after 1970 is still 2 seconds long.
SELECT '-- samples on both sides of 1970';
SELECT timeSeriesIntegralToGrid(1, 1, 0, 3)([-1, 1]::Array(DateTime64(0, 'UTC')), [1., 1.], 2);

-- A sample every 5 seconds from 0 to 450, where 3 of every 9 samples are missing, so some buckets are empty.
-- The window has 20 buckets, which is enough to keep it in two stacks, and it moves far enough to refill the stacks.
CREATE TABLE ts_long(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_long SELECT number * 5 AS timestamp, toInt64(number * 7 % 11) - 3 AS value
FROM numbers(91) WHERE number % 9 NOT IN (3, 4, 5);

SELECT '-- a long window';
SELECT timeSeriesIntegralToGrid(200, 450, 10, 200)(timestamp, value, 2) FROM ts_long;

-- The windows are (10, 30] and (15, 35]. The three strategies give three different results at both grid points.
SELECT '-- left point strategy';
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 0) FROM ts_raw_data;

SELECT '-- right point strategy';
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 1) FROM ts_raw_data;

SELECT '-- trapezoidal strategy';
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 2) FROM ts_raw_data;

-- The array has one strategy per grid point: the left value at 30 and the right value at 35.
-- The samples at 20, 25 and 30 are in both windows, and each window counts them with its own strategy.
SELECT '-- a strategy per grid point';
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, [0, 1]) FROM ts_raw_data;

-- A strategy that is not 0, 1 or 2 is not an error, like in Prometheus: the default strategy, the trapezoidal one,
-- is chosen. All five results are equal to the result of the trapezoidal strategy above.
SELECT '-- invalid strategy';
SELECT
    timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 3),
    timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, -1),
    timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 0.5),
    timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, nan),
    timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, inf)
FROM ts_raw_data;

-- A NaN counts as 0 with every strategy.
SELECT '-- NaN with every strategy';
SELECT
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [2, nan, 4], 0),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [2, nan, 4], 1),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [2, nan, 4], 2);

-- The long window again, kept in two stacks, with the other two strategies.
SELECT '-- long window, left point';
SELECT timeSeriesIntegralToGrid(200, 450, 10, 200)(timestamp, value, 0) FROM ts_long;

SELECT '-- long window, right point';
SELECT timeSeriesIntegralToGrid(200, 450, 10, 200)(timestamp, value, 1) FROM ts_long;

-- The strategy changes at every grid point: trapezoidal at 200, the left value at 210, the right value at 220,
-- and so on. Every window reads summaries that the window before it read with another strategy.
SELECT '-- long window, mixed strategies';
SELECT timeSeriesIntegralToGrid(200, 450, 10, 200)(timestamp, value, arrayMap(i -> (20 + i) % 3, range(26))) FROM ts_long;

-- The samples are one array of pairs, and the strategy follows it.
SELECT '-- samples as an array of pairs';
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(samples, 1), timeSeriesIntegralToGrid(30, 35, 5, 20)(samples, [0, 1])
FROM (SELECT groupArray((timestamp, value)) AS samples FROM ts_raw_data);

-- Every group of rows is aggregated to a state with the same strategy, and the states are merged.
SELECT '-- merged states with strategies';
SELECT timeSeriesIntegralToGridMerge(30, 35, 5, 20)(state)
FROM (SELECT timeSeriesIntegralToGridState(30, 35, 5, 20)(timestamp, value, 0) AS state FROM ts_raw_data GROUP BY timestamp % 3);
SELECT timeSeriesIntegralToGridMerge(30, 35, 5, 20)(state)
FROM (SELECT timeSeriesIntegralToGridState(30, 35, 5, 20)(timestamp, value, [0, 1]) AS state FROM ts_raw_data GROUP BY timestamp % 3);

-- The states are written to a table and read back, so the strategy goes through the serialization.
CREATE TABLE ts_states(state AggregateFunction(timeSeriesIntegralToGrid(30, 35, 5, 20), UInt32, Float64, Array(UInt8)))
ENGINE = MergeTree() ORDER BY tuple();

INSERT INTO ts_states
SELECT timeSeriesIntegralToGridState(30, 35, 5, 20)(timestamp, value, [0, 1]) FROM ts_raw_data GROUP BY timestamp % 3;

SELECT '-- states stored in a table';
SELECT timeSeriesIntegralToGridMerge(30, 35, 5, 20)(state) FROM ts_states;

SELECT '-- strategies that differ';
-- The strategy must be the same in every row.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, timestamp % 2)
FROM ts_raw_data; -- { serverError BAD_ARGUMENTS }

-- The strategy must be the same in every merged state.
SELECT timeSeriesIntegralToGridMerge(30, 35, 5, 20)(state)
FROM (SELECT timeSeriesIntegralToGridState(30, 35, 5, 20)(timestamp, value, timestamp % 3) AS state FROM ts_raw_data GROUP BY timestamp % 3); -- { serverError BAD_ARGUMENTS }

-- An array must have one value per grid point: two, not three.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, [0, 1, 2])
FROM ts_raw_data; -- { serverError BAD_ARGUMENTS }

SELECT '-- invalid arguments';
-- The strategy is missing. Two arguments are read as an array of pairs and a strategy, and the timestamp is not an array.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value)
FROM ts_raw_data; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- No arguments after the array of pairs.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(samples)
FROM (SELECT groupArray((timestamp, value)) AS samples FROM ts_raw_data); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- One argument too many.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 2, 2)
FROM ts_raw_data; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- The strategy is an argument, not a parameter.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20, 2)(timestamp, value)
FROM ts_raw_data; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- The strategy is a string.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, '2')
FROM ts_raw_data; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The strategy is a decimal, which is not a native number.
SELECT timeSeriesIntegralToGrid(30, 35, 5, 20)(timestamp, value, 2::Decimal(9, 2))
FROM ts_raw_data; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE ts_raw_data;
DROP TABLE ts_with_gap;
DROP TABLE ts_same_timestamp;
DROP TABLE ts_two_series;
DROP TABLE ts_long;
DROP TABLE ts_states;
