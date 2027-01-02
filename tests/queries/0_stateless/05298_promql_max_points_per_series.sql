-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- `promql_max_points_per_series` limits the resolution of a query evaluated over a range by the `prometheusQuery` table function:
-- the query is rejected if (end_time - start_time) / step is greater than the setting (11000 by default), and 0 means no limit.

SET enable_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = 0, end_time = 11001, step = 1); -- { serverError BAD_ARGUMENTS }
SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = 0, end_time = 10, step = 1) SETTINGS promql_max_points_per_series = 10;
SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = 0, end_time = 11, step = 1) SETTINGS promql_max_points_per_series = 10; -- { serverError BAD_ARGUMENTS }
SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = 0, end_time = 20000, step = 1) SETTINGS promql_max_points_per_series = 0;

-- The limit works the same way for a range which starts before 1970 and ends after it.
SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = -2, end_time = 8, step = 1) SETTINGS promql_max_points_per_series = 10;
SELECT length(samples) FROM prometheusQuery(ts, 'vector(1)', start_time = -2, end_time = 9, step = 1) SETTINGS promql_max_points_per_series = 10; -- { serverError BAD_ARGUMENTS }

-- A table created `AS prometheusQuery(...)` uses the setting of the query reading it, not of the query which created it.
DROP TABLE IF EXISTS ts_query;
SET promql_max_points_per_series = 10;
CREATE TABLE ts_query AS prometheusQuery(ts, 'vector(1)', start_time = 0, end_time = 20, step = 1);
SELECT length(samples) FROM ts_query SETTINGS promql_max_points_per_series = 0;

DROP TABLE ts_query;
DROP TABLE ts;
