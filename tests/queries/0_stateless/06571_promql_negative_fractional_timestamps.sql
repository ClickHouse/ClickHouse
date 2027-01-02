-- Tags: no-fasttest
-- PromQL needs ANTLR4, which is disabled in the fast-test build.

SET allow_experimental_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- Half a second before the Unix epoch is still in 1969.
SELECT value FROM prometheusQuery(ts, 'year(vector(-0.5))', 0);
SELECT value FROM prometheusQuery(ts, 'minute(vector(-60.5))', 0);

-- Without an argument, the date function uses the evaluation time at each step.
SELECT samples FROM prometheusQueryRange(ts, 'year()', -0.5, 0.5, 0.5);

DROP TABLE ts;
