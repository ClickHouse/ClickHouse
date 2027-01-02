-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- Nested `label_replace` and `label_join` are evaluated together in one query,
-- so the depth of subqueries in the generated SQL query doesn't depend on the number of the nested functions.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts;
CREATE TABLE ts ENGINE = TimeSeries;

-- The steps are 100 and 200, every range below is [50s], so a sample is visible only at its own step.
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('a', map('dc', 'x', 'host', '1'), [(toDateTime64(100, 3), 1)]),
    ('a', map('dc', 'x', 'host', '2'), [(toDateTime64(200, 3), 2)]),
    ('b', map('dc', 'x', 'host', '1'), [(toDateTime64(100, 3), 10)]),
    ('b', map('dc', 'x', 'host', '2'), [(toDateTime64(100, 3), 20)]);

SELECT '-- each function sees the labels set by the previous one';
SELECT tags, samples FROM prometheusQuery(ts, 'label_replace(label_join(label_replace(last_over_time(a[50s]), "node", "n$1", "host", "(.*)"), "id", "/", "dc", "node"), "id", "$1!", "id", "(.*)")', start_time = 100, end_time = 200, step = 100) ORDER BY ALL;

SELECT '-- series which get the same tags in the inner function are merged if they have values at different steps';
SELECT tags, samples FROM prometheusQuery(ts, 'label_join(label_replace(last_over_time(a[50s]), "host", "all", "host", ".+"), "id", "-", "dc", "host")', start_time = 100, end_time = 200, step = 100) ORDER BY ALL;

SELECT '-- series which get the same tags in the inner function are reported if they have values at the same step';
SELECT tags, samples FROM prometheusQuery(ts, 'label_join(label_replace(last_over_time(b[50s]), "host", "all", "host", ".+"), "id", "-", "dc", "host")', start_time = 100, end_time = 200, step = 100); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT '-- nested functions over a scalar';
SELECT tags, samples FROM prometheusQuery(ts, 'label_join(label_replace(vector(time()), "a", "x", "", ""), "b", "-", "a", "a")', start_time = 100, end_time = 200, step = 100) ORDER BY ALL;

SELECT '-- the arguments of every nested function are checked';
SELECT * FROM prometheusQuery(ts, 'label_replace(label_join(last_over_time(a[50s]), "", "-", "dc"), "p", "1", "", "")', start_time = 100, end_time = 200, step = 100); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'label_replace(label_replace(last_over_time(a[50s]), "p", "1", "", ""), "q", "2", "")', start_time = 100, end_time = 200, step = 100); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT * FROM prometheusQuery(ts, 'label_replace(label_replace(last_over_time(a[50s]), "p", "1", "", ""), "q", 2, "", "")', start_time = 100, end_time = 200, step = 100); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- `max_subquery_depth = 10` is enough for one function, and it's not enough for eight functions evaluated in separate subqueries.
SELECT '-- eight nested functions need the same depth of subqueries as one function';
SELECT tags, samples FROM prometheusQuery(ts, 'label_replace(label_join(label_replace(label_join(label_replace(label_join(label_replace(label_join(last_over_time(a[50s]), "l1", "-", "dc", "host"), "l2", "$1", "l1", "(.*)"), "l3", "-", "l2", "host"), "l4", "$1", "l3", "(.*)"), "l5", "-", "l4", "host"), "l6", "$1", "l5", "(.*)"), "l7", "-", "l6", "host"), "l8", "$1", "l7", "(.*)")', start_time = 100, end_time = 200, step = 100) ORDER BY ALL SETTINGS max_subquery_depth = 10;

DROP TABLE ts;
