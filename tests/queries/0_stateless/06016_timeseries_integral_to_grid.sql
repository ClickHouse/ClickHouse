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

SELECT '-- all samples in the window';
SELECT timeSeriesIntegralToGrid(35, 35, 0, 40)(timestamp, value) FROM ts_raw_data;

-- The samples at 10 and 60 are 50 seconds apart.
CREATE TABLE ts_with_gap(timestamp UInt32, value Float64) ENGINE = MergeTree() ORDER BY timestamp;

INSERT INTO ts_with_gap SELECT arrayJoin(*).1 AS timestamp, arrayJoin(*).2 AS value
FROM (select [(0, 1), (10, 2), (60, 3), (70, 4)]);

-- At 30 and at 60 the window has one sample, so the area is 0: the interval between the samples at 10 and 60
-- is not counted at 60, because the sample at 10 is out of the window.
-- At 40 and at 50 the window has no samples, so there is no value: the sample at 10 is on the open side at 40.
SELECT '-- a gap longer than the window';
SELECT timeSeriesIntegralToGrid(20, 70, 10, 30)(timestamp, value) FROM ts_with_gap;

-- Both samples around the gap are in the window, so the interval between them is counted in full: 2.5 x 50.
SELECT '-- a gap inside the window';
SELECT timeSeriesIntegralToGrid(70, 70, 0, 100)(timestamp, value) FROM ts_with_gap;

DROP TABLE ts_raw_data;
DROP TABLE ts_with_gap;
