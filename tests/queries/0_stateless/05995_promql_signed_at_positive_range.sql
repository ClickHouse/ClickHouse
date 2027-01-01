-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- As in Prometheus, the `@` modifier takes a signed timestamp,
-- and the range of a range selector and the range and step of a subquery must be greater than 0.

SET allow_experimental_time_series_table = 1;

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('x', map('job', 'a'), [(toDateTime64(-150, 3), 1.0), (toDateTime64(-100, 3), 2.0), (toDateTime64(-33, 3), 3.0), (toDateTime64(100, 3), 4.0)]);

SELECT 'signed @ timestamps select the sample at that time';
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -100)', time = 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ +100)', time = 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -3.3e1)', time = 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -1m40s offset -1m7s)', time = 1000);
SELECT value FROM prometheusQuery(ts, 'x @ -100', time = 1000);
SELECT value FROM prometheusQuery(ts, 'last_over_time(x[1m:10s] @ -40)', time = 1000);

SELECT 'non-finite @ timestamps are rejected';
SELECT * FROM prometheusQuery(ts, 'x @ +Inf', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x @ -Inf', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x @ NaN', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

SELECT 'zero or negative ranges and subquery steps are rejected';
SELECT * FROM prometheusQuery(ts, 'x[0s]', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'rate(x[0m])', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[0]', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[-1]', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[0s:1s]', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'max_over_time(x[0s:1s])', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[5m:0s]', time = 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'rate(x[0s])', start_time = 100, end_time = 200, step = 10); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

SELECT 'a subquery without a step is valid';
SELECT value FROM prometheusQuery(ts, 'count_over_time(x[5m:])', time = -40);

DROP TABLE ts;
