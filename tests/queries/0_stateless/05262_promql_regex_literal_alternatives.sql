-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

SET enable_time_series_table = 1;
-- A plan-based parallel replica cannot find the tags collected by `timeSeriesStoreTags`:
-- https://github.com/ClickHouse/ClickHouse/issues/131138
SET parallel_replicas_plan_based = 0;

DROP TABLE IF EXISTS rx;
CREATE TABLE rx ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;

INSERT INTO rx (metric_name, tags, samples) VALUES
    ('a_total', {'job':'api'}, [(1000, 1.)]),
    ('a_total', {'job':'myweb'}, [(1000, 2.)]),
    ('a_total', {'job':'api-server'}, [(1000, 3.)]),
    ('a_total', {'job':''}, [(1000, 4.)]),
    ('a_total', {'instance':'x'}, [(1000, 5.)]),
    ('a_total', {'job':'web'}, [(1000, 6.)]),
    ('b_total', {'job':'api'}, [(1000, 7.)]),
    ('c_total', {'job':'api'}, [(1000, 8.)]),
    ('a_total_x', {'job':'api'}, [(1000, 9.)]),
    ('xb_total', {'job':'api'}, [(1000, 10.)]);

SELECT '-- literal alternatives match whole values';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"api|web"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"(api|web)"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"(?:api|web)"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"(api|web)|foo"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"api"}', time = 1000) ORDER BY value);

SELECT '-- negative matcher returns the complement';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job!~"api|web"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job!~"(api|web)|foo"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job!~"api"}', time = 1000) ORDER BY value);

SELECT '-- the number of alternatives is not limited';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx,
    concat('a_total{job=~"', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(300)), '|'), '|api|web"}'), time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx,
    concat('a_total{job!~"', arrayStringConcat(arrayMap(i -> 'x' || toString(i), range(300)), '|'), '|api|web"}'), time = 1000) ORDER BY value);

SELECT '-- an empty alternative also matches a missing label';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"api|"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job!~"api|"}', time = 1000) ORDER BY value);

SELECT '-- a regex that is not a literal list keeps working';
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"api.*"}', time = 1000) ORDER BY value);
SELECT groupArray(value) FROM (SELECT value FROM prometheusQuery(rx, 'a_total{job=~"(my|)web"}', time = 1000) ORDER BY value);

SELECT '-- metric name alternatives equal the union of two equality selectors and use the primary key';
SELECT arraySort(groupArray((id, samples))) = (SELECT arraySort(groupArray((id, samples))) FROM (
        SELECT * FROM timeSeriesSelector(rx, 'a_total', min_time = 0, max_time = 2000, return_columns = 'id_samples') UNION ALL SELECT * FROM timeSeriesSelector(rx, 'b_total', min_time = 0, max_time = 2000, return_columns = 'id_samples'))),
    arraySort(arrayFlatten(groupArray(arrayMap(sample -> sample.2, samples))))
FROM timeSeriesSelector(rx, '{__name__=~"a_total|b_total"}', min_time = 0, max_time = 2000, return_columns = 'id_samples');
SELECT sum(length(samples)) FROM timeSeriesSelector(rx, '{__name__=~"a_total|b_total"}', min_time = 0, max_time = 2000, return_columns = 'id_samples') SETTINGS force_primary_key = 1;
SELECT sum(length(samples)) FROM timeSeriesSelector(rx, '{__name__=~"(a_total)|(b_total)"}', min_time = 0, max_time = 2000, return_columns = 'id_samples') SETTINGS force_primary_key = 1;
SELECT sum(length(samples)) FROM timeSeriesSelector(rx, '{__name__!~"a_total|b_total", job="api"}', min_time = 0, max_time = 2000, return_columns = 'id_samples');

DROP TABLE rx;
