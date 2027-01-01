-- Tags: no-fasttest
-- Tag no-fasttest: PromQL requires ANTLR4.
-- A subtree repeated in a PromQL query with the same evaluation range is converted once and shared;
-- the results must be the same as converting each occurrence separately.
-- Planning a PromQL query is slow with sanitizers and the thread fuzzer, so one query covers several cases where possible.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_repeated_subtrees;
CREATE TABLE ts_repeated_subtrees ENGINE = TimeSeries;

INSERT INTO ts_repeated_subtrees (metric_name, tags, samples)
SELECT 'm', map('job', 'j', 'instance', toString(number % 3), 'kind', if(number % 2 = 1, 'a', 'b')),
       arrayMap(i -> (toDateTime64(i * 15, 3), toFloat64(number * 100 + i * (number + 1))), range(1, 41))
FROM numbers(6);

SELECT '-- instant';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'max by (instance, w) (label_replace(m, "w", "$1", "instance", "(.*)")) or label_join(m, "w", "/", "instance")', time = 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'abs(vector(time())) + abs(vector(time()))', time = 300) ORDER BY ALL;

SELECT '-- range';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'rate(m[1m]) + rate(m[1m])', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'm + m * m and m', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'vector(1) + vector(1)', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'abs(vector(time())) + abs(vector(time()))', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;

SELECT '-- a subtree inside a scalar expression is not shared, the other occurrences still are';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'm * scalar(sum(m + m)) + m * scalar(sum(m)) + m * scalar(sum(m))', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;

SELECT '-- different evaluation ranges are not shared';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'max_over_time(m[3m:1m]) * max_over_time(m[3m:1m]) - m offset 1m', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;
-- The first two `m @ 300` are repeated over the range, the third one is not: max() is repeated instead.
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'm @ 300 * time() + m @ 300 + on () group_left () max(m @ 300)', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;

SELECT '-- different subtrees with the same shape are not shared';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'max_over_time(m{kind="a"}[1m]) - on (instance) max_over_time(m{kind="b"}[1m])', start_time = 120, end_time = 600, step = 60) ORDER BY ALL;

SELECT '-- a range function leaves `__name__` to an aggregation above it, but a shared one has no `__name__` elsewhere';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'max by (kind) (rate(m[1m])) / on (kind) min by (kind) (rate(m[1m])) or topk(1, rate(m[1m])) or rate(m[1m])', start_time = 120, end_time = 600, step = 240) ORDER BY ALL;

SELECT '-- inside an IN set built at runtime';
SELECT number FROM numbers(1000) WHERE number IN (SELECT toUInt64(value) FROM prometheusQuery(ts_repeated_subtrees, 'm{instance="0"} + m{instance="0"}', time = 300)) ORDER BY ALL;

SELECT '-- a repeated selector returns or reads `__name__` after abs drops it';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'abs(m{instance="0"}) > 30 or m{instance="0"}', time = 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'abs(m{instance="0"}) > 30 or label_replace(m{instance="0"}, "n", "$1", "__name__", "(.+)")', start_time = 300, end_time = 360, step = 60) ORDER BY ALL;

SELECT '-- without materialized CTEs';
-- the analyzer warns that MATERIALIZED is ignored with the setting disabled
SET send_logs_level = 'error';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'rate(m[1m]) + rate(m[1m])', start_time = 120, end_time = 600, step = 60) ORDER BY ALL SETTINGS enable_materialized_cte = 0;
SET send_logs_level = 'warning';

DROP TABLE ts_repeated_subtrees;
