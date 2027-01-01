-- Tags: no-fasttest
-- Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

-- The value label of `count_values` replaces a label of the series with the same name, and `without` can remove it.

DROP TABLE IF EXISTS prometheus;

SET session_timezone = 'UTC';
SET allow_experimental_time_series_table = 1;

CREATE TABLE prometheus ENGINE = TimeSeries;

INSERT INTO prometheus (metric_name, tags, samples) VALUES
    ('m', map('job', 'a', 'host', 'h1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 1), (toDateTime64(120, 3), 0)]),
    ('m', map('job', 'a', 'host', 'h2'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2.5), (toDateTime64(120, 3), -0.)]),
    ('m', map('job', 'b', 'host', 'h3'), [(toDateTime64(110, 3), 1), (toDateTime64(120, 3), nan)]),
    ('m', map('job', 'b', 'host', 'h4'), [(toDateTime64(120, 3), -nan)]),
    ('n', map('job', 'b', 'host', 'h5'), [(toDateTime64(100, 3), 1), (toDateTime64(120, 3), inf)]);

SELECT '-- no grouping';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values("v", {__name__=~"m|n"})', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- by a label';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values by (job) ("v", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- by a label that the value replaces';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values by (job) ("job", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- by the metric name';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values by (__name__) ("v", {__name__=~"m|n"})', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- the value replaces the metric name';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values by (job) ("__name__", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- without a label, the value replaces another one';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values without (host) ("job", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- without the value label';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values without (host, v) ("v", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- without the metric name, which the value cannot replace';
SELECT tags, samples FROM prometheusQuery('prometheus', 'count_values without (host) ("__name__", m)', start_time = 100, end_time = 120, step = 10) ORDER BY toString(tags);
SELECT '-- the value label is built after the samples are counted, not for each sample';
SELECT arrayLastIndex(line -> line LIKE '%FUNCTION timeSeriesPrometheusValueToString(%', plan) BETWEEN 1 AND arrayFirstIndex(line -> line LIKE '%Aggregating%', plan)
FROM (SELECT groupArray(explain) AS plan FROM (EXPLAIN actions = 1, compact = 0, pretty = 0 SELECT * FROM prometheusQuery('prometheus', 'count_values by (job) ("v", m)', start_time = 100, end_time = 120, step = 10)));
SELECT '-- many steps: memory must not grow with the square of their number';
SELECT tags, length(samples), arraySum(s -> s.2, samples) FROM prometheusQuery('prometheus', 'count_values("v", m)', start_time = 100, end_time = 120, step = 0.002) ORDER BY toString(tags) SETTINGS max_memory_usage = '500M';

DROP TABLE prometheus;
