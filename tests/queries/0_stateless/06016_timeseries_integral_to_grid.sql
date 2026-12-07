-- Tests the aggregate function `timeSeriesIntegralToGrid`: the area under a series over a window, in value x seconds,
-- for every point of a grid. The expected values are the results of the PromQL function `integral` in Prometheus 3.16.0.
--
-- The parameters are the start, the end and the step of the grid, and the window, all in seconds.
-- A grid with one point has the same start and end, and a step of 0.
-- The window of a grid point is open on the left and closed on the right: the window of 20 seconds at 30 is (10, 30].
-- The area is the sum over the intervals between neighbouring samples of the average of the two values times
-- the seconds between them. An interval is counted only when both of its samples are in the window.

SET enable_time_series_aggregate_functions = 1;

-- A sample every 5 seconds.
CREATE TABLE ts_raw_data(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_raw_data SELECT arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 0), (5, 2), (10, 4), (15, 4), (20, 2), (25, 0), (30, 2), (35, 6)]);

-- The step is twice the distance between samples. The windows at 20 and 30 share the samples at 15 and 20.
SELECT '-- several samples in a bucket';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value) FROM ts_raw_data;

-- The windows are (-5, 20] and (5, 30]. The end of the grid is not on a step, so the last grid point is 30.
SELECT '-- window is not a multiple of step';
SELECT timeSeriesIntegralToGrid(20, 35, 10, 25)(timestamp, value) FROM ts_raw_data;

-- The window is (10, 35]: the sample at 10 is on the open side and is not used.
SELECT '-- one grid point';
SELECT timeSeriesIntegralToGrid(35, 35, 0, 25)(timestamp, value) FROM ts_raw_data;

-- One sample has no interval: the area is 0, not NULL.
SELECT '-- one sample in the window';
SELECT timeSeriesIntegralToGrid(20, 20, 0, 5)(timestamp, value) FROM ts_raw_data;

-- The samples at 10 and 60 are 50 seconds apart.
CREATE TABLE ts_with_gap(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_with_gap SELECT arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 1), (10, 2), (60, 3), (70, 4)]);

-- At 30 and at 60 the window has one sample, so the area is 0: the interval between the samples at 10 and 60
-- is not counted at 60, because the sample at 10 is out of the window.
-- At 40 and at 50 the window has no samples, so there is no value: the sample at 10 is on the open side at 40.
SELECT '-- a gap longer than the window';
SELECT timeSeriesIntegralToGrid(20, 70, 10, 30)(timestamp, value) FROM ts_with_gap;

-- All the windows hold the samples at 10 and 60, with four empty buckets between them, so the interval between them
-- is counted in full: 2.5 x 50. The sample at 70 enters at 70.
SELECT '-- a gap inside the window';
SELECT timeSeriesIntegralToGrid(60, 80, 10, 100)(timestamp, value) FROM ts_with_gap;

-- The windows are (3, 10], (13, 20] and (23, 30]. The samples between two windows are not used,
-- and no interval connects the samples of two windows.
--- Note: It executes in two stacks, because the step is longer than the window.
SELECT '-- step is longer than the window';
SELECT timeSeriesIntegralToGrid(10, 30, 10, 7)(timestamp, value) FROM ts_raw_data;

-- Prometheus returns no series for this one; here every grid point is empty.
SELECT '-- no samples at all';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value) FROM ts_raw_data WHERE 0;

-- The same samples as in `ts_raw_data`, with one more sample at 10. Of two samples with the same timestamp the larger is used.
CREATE TABLE ts_same_timestamp(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_same_timestamp SELECT timestamp, value FROM ts_raw_data;
INSERT INTO ts_same_timestamp VALUES (10, 1);

SELECT '-- two samples with the same timestamp';
SELECT timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value) FROM ts_same_timestamp;

-- Every group of rows is aggregated to a state, and the states are merged.
SELECT '-- merged states';
SELECT timeSeriesIntegralToGridMerge(20, 30, 10, 20)(state)
FROM (SELECT timeSeriesIntegralToGridState(20, 30, 10, 20)(timestamp, value) AS state FROM ts_raw_data GROUP BY timestamp % 3);

CREATE TABLE ts_two_series(series String, timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY (series, timestamp);

INSERT INTO ts_two_series SELECT 'a', timestamp, value FROM ts_raw_data;
INSERT INTO ts_two_series SELECT 'b', arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 10), (5, 10), (10, 10), (15, 0), (20, 0), (25, 5), (30, 5), (35, 5)]);

SELECT '-- several series';
SELECT series, timeSeriesIntegralToGrid(20, 30, 10, 20)(timestamp, value) FROM ts_two_series GROUP BY series ORDER BY series;

-- The timestamps are 0, 0.5 and 1.5 seconds. The windows are (-8, 2] and (0, 1.5].
SELECT '-- timestamps with milliseconds';
WITH arrayMap(x -> toDateTime64(x, 3, 'UTC'), [0, 0.5, 1.5]) AS timestamps, [2, 4, 6]::Array(Float64) AS values
SELECT
    timeSeriesIntegralToGrid(2, 2, 0, 10)(timestamps, values),
    timeSeriesIntegralToGrid(1.5, 1.5, 0, 1.5)(timestamps, values);

-- A NaN counts as 0, so the samples next to it still give an area.
SELECT '-- NaN';
SELECT
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [2, nan, 4]),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [nan, nan, nan]);

-- Infinities of both signs in one window give NaN.
SELECT '-- infinity';
SELECT
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [1, inf, 1]),
    timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20]::Array(UInt32), [inf, -inf, 1]);

-- The sum of two neighbouring values is larger than the largest Float64 number, their average is not.
SELECT '-- values near the Float64 limit';
SELECT
    timeSeriesIntegralToGrid(1, 1, 0, 10)([0, 1, 2]::Array(UInt32), [1.5e308, 1.5e308, -1.5e308]),
    timeSeriesIntegralToGrid(2, 2, 0, 10)([0, 1, 2]::Array(UInt32), [1.5e308, 1.5e308, -1.5e308]);

-- The large values cancel out and the small ones remain. The data is `metricbignum` from the tests of Prometheus.
SELECT '-- small values next to large ones';
SELECT timeSeriesIntegralToGrid(60, 60, 0, 120)([0, 10, 20, 30, 40, 50, 60]::Array(UInt32), [0, 1, 1e100, 1, -1e100, 1, 0]);

-- A sample every 5 seconds from 0 to 450, where 3 of every 9 samples are missing, so some buckets are empty.
-- The window has 20 buckets, which is enough to keep it in two stacks, and it moves far enough to refill the stacks.
CREATE TABLE ts_long(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_long SELECT number * 5 AS timestamp, toInt64(number * 7 % 11) - 3 AS value
FROM numbers(91) WHERE number % 9 NOT IN (3, 4, 5);

SELECT '-- a long window';
SELECT timeSeriesIntegralToGrid(200, 450, 10, 200)(timestamp, value) FROM ts_long;

DROP TABLE ts_raw_data;
DROP TABLE ts_with_gap;
DROP TABLE ts_same_timestamp;
DROP TABLE ts_two_series;
DROP TABLE ts_long;
