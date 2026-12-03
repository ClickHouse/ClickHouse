-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Tests the PromQL function `integral`: the area under a series over a window, in value x seconds.
-- The second argument selects the height of each interval between two samples:
-- 0 is the left sample, 1 is the right sample, 2 (the default) is the average of both.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- `metric` has a sample every 10 seconds. `irregular` has intervals of 10 and 30 seconds.
-- `with_nan` has one number between NaN samples. `single` has one sample. `with_inf` has both infinities.
-- `large` has values whose sum overflows.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('metric', map(), [(toDateTime64(0, 3), 1), (toDateTime64(10, 3), 2), (toDateTime64(20, 3), 3), (toDateTime64(30, 3), 4), (toDateTime64(40, 3), 5)]),
    ('irregular', map('host', 'a'), [(toDateTime64(0, 3), 2), (toDateTime64(10, 3), 4), (toDateTime64(40, 3), 10)]),
    ('with_nan', map(), [(toDateTime64(0, 3), nan), (toDateTime64(10, 3), nan), (toDateTime64(20, 3), 1), (toDateTime64(30, 3), nan)]),
    ('single', map(), [(toDateTime64(40, 3), 7)]),
    ('with_inf', map(), [(toDateTime64(0, 3), 1), (toDateTime64(10, 3), inf), (toDateTime64(20, 3), 1), (toDateTime64(30, 3), -inf), (toDateTime64(40, 3), 1)]),
    ('large', map('sign', 'positive'), [(toDateTime64(0, 3), 1e308), (toDateTime64(1, 3), 1e308)]),
    ('large', map('sign', 'negative'), [(toDateTime64(0, 3), -1e308), (toDateTime64(1, 3), -1e308)]);


SELECT '-- default strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 2)', 55);

SELECT '-- left and right strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 0)', 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 1)', 55);

SELECT '-- irregular intervals';
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m])', 55);
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m], 0)', 55);
SELECT * FROM prometheusQuery(ts, 'integral(irregular[1m], 1)', 55);

SELECT '-- part of the samples';
SELECT * FROM prometheusQuery(ts, 'integral(metric[25s])', 40);

SELECT '-- NaN counts as zero';
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s])', 20);
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s], 0)', 20);
SELECT * FROM prometheusQuery(ts, 'integral(with_nan[20s], 1)', 20);

SELECT '-- one sample';
SELECT * FROM prometheusQuery(ts, 'integral(single[1m])', 55);

SELECT '-- no samples';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m])', 1000);

SELECT '-- infinities';
SELECT * FROM prometheusQuery(ts, 'integral(with_inf[1m])', 55);

SELECT '-- no overflow in the average';
SELECT * FROM prometheusQuery(ts, 'integral(large[2s])', 1) ORDER BY ALL;

SELECT '-- several series';
SELECT * FROM prometheusQuery(ts, 'integral({__name__=~"metric|irregular"}[1m])', 55) ORDER BY ALL;

-- Logs a warning and falls back to default strategy if the strategy is invalid.
SELECT '-- invalid strategy';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 3)', 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], -1)', 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], 0.5)', 55);
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], NaN)', 55);

SELECT '-- strategy from an expression';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m], scalar(vector(1)))', 55);

SELECT '-- strategy per step';
SELECT * FROM prometheusQueryRange(ts, 'integral(metric[1m], time() - 55)', 55, 57, 1);

SELECT '-- range query';
SELECT * FROM prometheusQueryRange(ts, 'integral(metric[1m])', 0, 40, 10);

SELECT '-- over a subquery';
SELECT * FROM prometheusQuery(ts, 'integral(vector(1)[40s:10s])', 40);

SELECT '-- in an expression';
SELECT * FROM prometheusQuery(ts, 'integral(metric[1m]) / 10', 55);

SELECT '-- wrong arguments';
-- TODO

DROP TABLE ts;
