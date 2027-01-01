-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The PromQL functions `start` and `end` return the start and the end of the query's evaluation range in seconds,
-- the same value at every step. In an instant query both return the evaluation time.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

SELECT '-- range query';
SELECT * FROM prometheusQuery(ts, 'start()', start_time = 100, end_time = 130, step = 10);
SELECT * FROM prometheusQuery(ts, 'end()', start_time = 100, end_time = 130, step = 10);

SELECT '-- end is not on a step';
SELECT * FROM prometheusQuery(ts, 'end()', start_time = 100, end_time = 135, step = 10);

SELECT '-- instant query';
SELECT * FROM prometheusQuery(ts, 'start()', time = 100);
SELECT * FROM prometheusQuery(ts, 'end()', time = 100);

SELECT '-- not the evaluation time';
SELECT * FROM prometheusQuery(ts, 'time() - start()', start_time = 100, end_time = 130, step = 10);
SELECT * FROM prometheusQuery(ts, 'end() - time()', start_time = 100, end_time = 130, step = 10);

SELECT '-- arithmetic';
SELECT * FROM prometheusQuery(ts, 'end() - start()', start_time = 10, end_time = 30, step = 10);
SELECT * FROM prometheusQuery(ts, '(end() + start()) / 2', start_time = 10, end_time = 30, step = 10);
SELECT * FROM prometheusQuery(ts, 'start() + range()', start_time = 10, end_time = 30, step = 10);
SELECT * FROM prometheusQuery(ts, 'end() - range()', start_time = 10, end_time = 30, step = 10);

SELECT '-- as a vector';
SELECT * FROM prometheusQuery(ts, 'vector(start())', start_time = 0, end_time = 20, step = 10);
SELECT * FROM prometheusQuery(ts, 'vector(end())', start_time = 0, end_time = 20, step = 10);

SELECT '-- fractional time';
SELECT * FROM prometheusQuery(ts, 'start()', time = 100.5);
SELECT * FROM prometheusQuery(ts, 'end()', start_time = 100.25, end_time = 100.75, step = 0.25);

SELECT '-- inside a subquery';
SELECT * FROM prometheusQuery(ts, 'max_over_time(vector(start())[20s:10s])', start_time = 100, end_time = 130, step = 10);
SELECT * FROM prometheusQuery(ts, 'min_over_time(vector(end())[20s:10s])', start_time = 100, end_time = 130, step = 10);

SELECT '-- arguments are not accepted';
SELECT * FROM prometheusQuery(ts, 'start(1)', time = 100); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'end(1)', time = 100); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

DROP TABLE ts;
