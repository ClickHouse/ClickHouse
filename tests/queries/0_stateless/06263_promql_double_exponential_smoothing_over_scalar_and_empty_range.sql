-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The degenerate inputs of the PromQL function `double_exponential_smoothing(v, sf, tf)`
-- (applyFunctionDoubleExponentialSmoothing in src/Storages/TimeSeries/PrometheusQueryToSQL/): an evaluation range
-- without a single step, an empty range vector, and a range vector made from a scalar instead of a selector.
-- The smoothing itself follows the formula of `timeSeriesDoubleExponentialSmoothingToGrid` (level and trend, the
-- result of a window is its last smoothed value), and a function result carries no `__name__` and, over a scalar,
-- no tags at all, like Prometheus's `double_exponential_smoothing`.
-- The ordinary windows, the factors and the rejected arguments are covered by 05876_promql_double_exponential_smoothing.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The series of 05876: not a straight line, with a gap between 140 and 190 seconds.
INSERT INTO ts (metric_name, tags, samples)
VALUES ('m', map('host', 'h1'),
    [(toDateTime64(110, 3), 1),
    (toDateTime64(120, 3), 1),
    (toDateTime64(130, 3), 3),
    (toDateTime64(140, 3), 4),
    (toDateTime64(190, 3), 5),
    (toDateTime64(200, 3), 5),
    (toDateTime64(210, 3), 8)]);

-- The window (105, 150] holds the samples {1, 1, 3, 4}, which give 3.25. The two queries below wrap exactly this
-- expression, so each of them would return this value if its range were not empty.
SELECT '-- a window with samples';
SELECT tags, value FROM prometheusQuery(ts, 'double_exponential_smoothing(m[45s], 0.5, 0.5)', time = 150);

-- In a subquery `<expression>[<range>:<step>]` the inner expression is evaluated on the range
-- [<range_start> - <range> + <step>, <range_end>], both ends rounded down to a multiple of <step>. A range shorter
-- than the step leaves that interval empty, so the smoothing node has no step to evaluate at all and no result.
SELECT '-- an empty evaluation range produces no rows';
SELECT tags, value FROM prometheusQuery(ts, 'last_over_time(double_exponential_smoothing(m[45s], 0.5, 0.5)[1s:1m])', time = 150);

-- `vector(1)[1s:1m]` is such an empty subquery itself, so here the range vector of the function is the empty one.
SELECT '-- an empty range vector produces no rows';
SELECT tags, value FROM prometheusQuery(ts, 'double_exponential_smoothing(vector(1)[1s:1m], 0.5, 0.5)', time = 150);

-- A range vector made from a scalar has no series of its own, so the result is one series without tags, with a value
-- at every step. The subquery `[45s:15s]` of the three queries below is evaluated at 60, 75, ..., 210 seconds, so the
-- window of every step of the grid 90, 105, ..., 210 holds three samples.

-- `vector(1)` is the same number at every step of the subquery, which makes every window a constant series, and a
-- constant series smooths to itself: the level stays 1 and the trend stays 0.
SELECT '-- a range vector made from a constant scalar';
SELECT * FROM prometheusQuery(ts, 'double_exponential_smoothing(vector(1)[45s:15s], 0.5, 0.5)', start_time = 90, end_time = 210, step = 15);

-- `scalar(sum(m @ 150))` is one number for the whole query, read when it runs. The `@` fixes the evaluation of the
-- selector at 150 seconds, where the last sample is the one of 140 seconds, so the scalar is 4 at every step.
SELECT '-- a range vector made from a scalar read when the query runs';
SELECT * FROM prometheusQuery(ts, 'double_exponential_smoothing(vector(scalar(sum(m @ 150)))[45s:15s], 0.5, 0.5)', start_time = 90, end_time = 210, step = 15);

-- `time()` is the timestamp of the step, so every window of the subquery is a straight line with the slope of one
-- second per second. Smoothing a straight line reproduces it, so the result of each step is its own timestamp.
SELECT '-- a range vector made from a scalar that changes with the step';
SELECT * FROM prometheusQuery(ts, 'double_exponential_smoothing(vector(time())[45s:15s], 0.5, 0.5)', start_time = 90, end_time = 210, step = 15);

DROP TABLE ts;
