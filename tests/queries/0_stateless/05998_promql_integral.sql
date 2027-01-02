-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Tests the PromQL function `integral`: the area under a series over a window, in value x seconds.
-- The second argument selects the height of each interval between two samples:
-- 0 is the left sample, 1 is the right sample, 2 (the default) is the average of both.
-- The series `large` and `with_inf` and their expected values are the ones of the Prometheus test file
-- `promqltest/testdata/functions.test`; every other expected value was checked on Prometheus 3.16.0.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- `metric` has a sample every 10 seconds. `irregular` has intervals of 10 and 30 seconds.
-- `with_nan` has one number between NaN samples. `single` has one sample. `with_inf` has both infinities.
-- `large` has values whose sum overflows. The samples of `unsorted` are not in the order of time.
-- Upstream, `large` is `integral_large{sign="positive"} 1e308 1e308` and `integral_large{sign="negative"} -1e308 -1e308`
-- loaded every second, and `with_inf` is `metricinf 1 Inf 1 -Inf 1` loaded every 10 seconds.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('metric', map(), [(toDateTime64(0, 3), 1), (toDateTime64(10, 3), 2), (toDateTime64(20, 3), 3), (toDateTime64(30, 3), 4), (toDateTime64(40, 3), 5)]),
    ('irregular', map('host', 'a'), [(toDateTime64(0, 3), 2), (toDateTime64(10, 3), 4), (toDateTime64(40, 3), 10)]),
    ('with_nan', map(), [(toDateTime64(0, 3), nan), (toDateTime64(10, 3), nan), (toDateTime64(20, 3), 1), (toDateTime64(30, 3), nan)]),
    ('single', map(), [(toDateTime64(40, 3), 7)]),
    ('with_inf', map(), [(toDateTime64(0, 3), 1), (toDateTime64(10, 3), inf), (toDateTime64(20, 3), 1), (toDateTime64(30, 3), -inf), (toDateTime64(40, 3), 1)]),
    ('large', map('sign', 'positive'), [(toDateTime64(0, 3), 1e308), (toDateTime64(1, 3), 1e308)]),
    ('large', map('sign', 'negative'), [(toDateTime64(0, 3), -1e308), (toDateTime64(1, 3), -1e308)]),
    ('unsorted', map(), [(toDateTime64(20, 3), 3), (toDateTime64(0, 3), 1), (toDateTime64(10, 3), 2)]);


SELECT '-- default strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 2)', time = 55);

SELECT '-- left and right strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 0)', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 1)', time = 55);

SELECT '-- irregular intervals';
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m])', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m], 0)', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m], 1)', time = 55);

SELECT '-- part of the samples';
SELECT * FROM prometheusQuery(ts, 'integral(metric[25s])', time = 40);

SELECT '-- NaN counts as zero';
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s])', time = 20);
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s], 0)', time = 20);
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s], 1)', time = 20);

SELECT '-- one sample';
SELECT * FROM prometheusQuery(ts, 'integral(single[1m])', time = 55);

SELECT '-- no samples';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', time = 1000);

SELECT '-- infinities';
SELECT * FROM prometheusQuery(ts, 'integral(with_inf[1m])', time = 55);

SELECT '-- no overflow in the average';
SELECT * FROM prometheusQuery(ts, 'integral(large[2s])', time = 1) ORDER BY ALL;

SELECT '-- several series';
SELECT * FROM prometheusQuery(ts, 'integral({__name__=~"metric|irregular"}[1m])', time = 55) ORDER BY ALL;

-- A strategy that is not 0, 1 or 2 means the default one, like in Prometheus.
SELECT '-- invalid strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 3)', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], -1)', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 0.5)', time = 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], NaN)', time = 55);

SELECT '-- strategy from an expression';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], scalar(vector(1)))', time = 55);

SELECT '-- strategy per step';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], time() - 55)', start_time = 55, end_time = 57, step = 1);
SELECT * FROM prometheusQuery(ts, 'integral({__name__=~"metric|irregular"}[1m], time() - 55)', start_time = 55, end_time = 57, step = 1) ORDER BY ALL;
-- The offset moves the window from the samples at 20, 30 and 40 to the ones at 10, 20 and 30.
SELECT * FROM prometheusQuery(ts, 'integral(metric[25s] offset 10s, time() - 40)', start_time = 40, end_time = 42, step = 1);

SELECT '-- range query';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', start_time = 0, end_time = 40, step = 10);

-- The window is not a multiple of the step, and the end of the range is not on a step.
SELECT '-- range end off a step';
SELECT * FROM prometheusQuery(ts, 'integral(metric[25s])', start_time = 0, end_time = 45, step = 10);

SELECT '-- range with one point';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', start_time = 30, end_time = 30, step = 10);

-- The window moves back by 10 seconds, so it holds the samples at 10, 20 and 30 instead of 20, 30 and 40.
SELECT '-- offset';
SELECT * FROM prometheusQuery(ts, 'integral(metric[25s] offset 10s)', time = 40);

SELECT '-- unsorted samples';
SELECT * FROM prometheusQuery(ts, 'integral(unsorted[1m])', time = 55);

SELECT '-- over a subquery';
SELECT * FROM prometheusQuery(ts, 'integral(vector(1)[40s:10s])', time = 40);
SELECT * FROM prometheusQuery(ts, 'integral(metric[40s:10s], 0)', time = 40);

SELECT '-- in an expression';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m]) / 10', time = 55);

-- A strategy that changes with the evaluation time is not supported when the range vector has a fixed @;
-- a literal strategy is. The window at 20 holds three samples, the windows of the steps hold five.
SELECT '-- strategy per step with @';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m] @ 20, time() - 55)', start_time = 55, end_time = 57, step = 1); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m] @ 20, 1)', start_time = 55, end_time = 57, step = 1);

-- The date function keeps the expression on the full grid even though the strategy is always 1.
SELECT '-- fixed @ with a date function';
SELECT * FROM prometheusQueryRange(ts, 'integral(metric[1m] @ 20, scalar(day_of_month(vector(0))))', 55, 57, 1);
SELECT * FROM prometheusQueryRange(ts, 'scalar(integral(metric[1m] @ 20, scalar(day_of_month(vector(0)))))', 55, 57, 1);
SELECT * FROM prometheusQueryRange(ts, 'absent(integral(metric[1m] @ 20, scalar(day_of_month(vector(0)))))', 55, 57, 1);
SELECT * FROM prometheusQuery(ts, 'sum_over_time(integral(metric[1m] @ 20, scalar(day_of_month(vector(0))))[3s:1s])', 57);

-- No arguments, too many arguments, a first argument that is not a range vector, a strategy that is not a scalar.
SELECT '-- wrong arguments';
SELECT * FROM prometheusQuery(ts, 'integral()', time = 55); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 1, 2)', time = 55); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'integral(metric)', time = 55); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], metric)', time = 55); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

DROP TABLE ts;
