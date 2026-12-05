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
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -100)', 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ +100)', 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -3.3e1)', 1000);
SELECT value FROM prometheusQuery(ts, 'timestamp(x @ -1m40s offset -1m7s)', 1000);
SELECT value FROM prometheusQuery(ts, 'x @ -100', 1000);
SELECT value FROM prometheusQuery(ts, 'last_over_time(x[1m:10s] @ -40)', 1000);

SELECT 'non-finite @ timestamps are rejected';
SELECT * FROM prometheusQuery(ts, 'x @ +Inf', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x @ -Inf', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x @ NaN', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

SELECT 'zero or negative ranges and subquery steps are rejected';
SELECT * FROM prometheusQuery(ts, 'x[0s]', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'rate(x[0m])', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[0]', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[-1]', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[0s:1s]', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'max_over_time(x[0s:1s])', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'x[5m:0s]', 1000); -- { serverError CANNOT_PARSE_PROMQL_QUERY }
SELECT * FROM prometheusQueryRange(ts, 'rate(x[0s])', 100, 200, 10); -- { serverError CANNOT_PARSE_PROMQL_QUERY }

SELECT 'a subquery without a step is valid';
-- It is evaluated with the default step, which is set here as it was before it became a setting.
SELECT value FROM prometheusQuery(ts, 'count_over_time(x[5m:])', -40) SETTINGS promql_default_subquery_step = 15;

DROP TABLE ts;
