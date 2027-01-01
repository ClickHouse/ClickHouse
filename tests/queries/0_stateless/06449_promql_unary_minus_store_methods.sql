-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The PromQL unary operators '+' and '-', i.e. applyUnaryOperator in
-- src/Storages/TimeSeries/PrometheusQueryToSQL/applyUnaryOperator.cpp. That function switches over the
-- way its argument is stored, and every branch must keep the shape of the result (its rows and its group
-- columns) and only change the sign of the values. The branches reached here are an argument that is
-- empty by construction (clamp() with min > max), a single scalar (scalar() in an instant query),
-- a scalar grid (scalar() in a range query) and a vector grid (a selector).
-- Expected behaviour per the Prometheus documentation: Querying/Operators, "Unary operators"
-- ('-' negates an instant vector and, being an arithmetic operation, drops the metric name, while '+'
-- returns its argument unchanged); Querying/Functions, clamp() "Return an empty vector if min > max".

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

INSERT INTO ts (metric_name, tags, samples) VALUES
    ('m', map('host', 'h1'), [(toDateTime64(100, 3), 1.5), (toDateTime64(110, 3), 2.5)]),
    ('m', map('host', 'h2'), [(toDateTime64(100, 3), -4.0), (toDateTime64(110, 3), 6.0)]);

SELECT '-- empty argument: clamp() with min > max is empty and the minus keeps it empty';
SELECT count() FROM prometheusQuery(ts, 'clamp(m, 1, -1)', time = 110);
SELECT count() FROM prometheusQuery(ts, '-clamp(m, 1, -1)', time = 110);

SELECT '-- single scalar: scalar() in an instant query, the one value is negated';
SELECT value FROM prometheusQuery(ts, 'scalar(m{host="h1"})', time = 110);
SELECT value FROM prometheusQuery(ts, '-scalar(m{host="h1"})', time = 110);

SELECT '-- scalar grid: scalar() in a range query, every time step is negated';
SELECT arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples)
FROM prometheusQuery(ts, 'scalar(m{host="h1"})', start_time = 100, end_time = 110, step = 10);
SELECT arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples)
FROM prometheusQuery(ts, '-scalar(m{host="h1"})', start_time = 100, end_time = 110, step = 10);

SELECT '-- vector grid: both series stay, their values are negated and __name__ is dropped';
SELECT tags, value FROM prometheusQuery(ts, 'm', time = 110) ORDER BY ALL;
SELECT tags, value FROM prometheusQuery(ts, '-m', time = 110) ORDER BY ALL;
SELECT tags, arrayMap(x -> (toUnixTimestamp64Second(x.1), x.2), samples)
FROM prometheusQuery(ts, '-m', start_time = 100, end_time = 110, step = 10) ORDER BY ALL;

SELECT '-- unary plus returns its argument unchanged, __name__ included';
SELECT tags, value FROM prometheusQuery(ts, '+m', time = 110) ORDER BY ALL;

DROP TABLE ts;
