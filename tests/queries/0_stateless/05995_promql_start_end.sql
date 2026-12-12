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
SELECT * FROM prometheusQueryRange(ts, 'start()', 100, 130, 10);
SELECT * FROM prometheusQueryRange(ts, 'end()', 100, 130, 10);

SELECT '-- end is not on a step';
SELECT * FROM prometheusQueryRange(ts, 'end()', 100, 135, 10);

SELECT '-- instant query';
SELECT * FROM prometheusQuery(ts, 'start()', 100);
SELECT * FROM prometheusQuery(ts, 'end()', 100);

SELECT '-- not the evaluation time';
SELECT * FROM prometheusQueryRange(ts, 'time() - start()', 100, 130, 10);
SELECT * FROM prometheusQueryRange(ts, 'end() - time()', 100, 130, 10);

SELECT '-- arithmetic';
SELECT * FROM prometheusQueryRange(ts, 'end() - start()', 10, 30, 10);
SELECT * FROM prometheusQueryRange(ts, '(end() + start()) / 2', 10, 30, 10);
SELECT * FROM prometheusQueryRange(ts, 'start() + range()', 10, 30, 10);
SELECT * FROM prometheusQueryRange(ts, 'end() - range()', 10, 30, 10);

SELECT '-- as a vector';
SELECT * FROM prometheusQueryRange(ts, 'vector(start())', 0, 20, 10);
SELECT * FROM prometheusQueryRange(ts, 'vector(end())', 0, 20, 10);

SELECT '-- fractional time';
SELECT * FROM prometheusQuery(ts, 'start()', 100.5);
SELECT * FROM prometheusQueryRange(ts, 'end()', 100.25, 100.75, 0.25);

SELECT '-- inside a subquery';
SELECT * FROM prometheusQueryRange(ts, 'max_over_time(vector(start())[20s:10s])', 100, 130, 10);
SELECT * FROM prometheusQueryRange(ts, 'min_over_time(vector(end())[20s:10s])', 100, 130, 10);

SELECT '-- arguments are not accepted';
SELECT * FROM prometheusQuery(ts, 'start(1)', 100); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'end(1)', 100); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

DROP TABLE ts;
