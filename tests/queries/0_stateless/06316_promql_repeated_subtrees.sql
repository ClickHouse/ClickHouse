-- Tags: no-fasttest
-- Tag no-fasttest: PromQL requires ANTLR4.
-- A subtree repeated in a PromQL query with the same evaluation range is converted once and shared;
-- the results must be the same as converting each occurrence separately.

SET enable_time_series_table = 1;
SET session_timezone = 'UTC';

DROP TABLE IF EXISTS ts_repeated_subtrees;
CREATE TABLE ts_repeated_subtrees ENGINE = TimeSeries;

INSERT INTO ts_repeated_subtrees (metric_name, tags, samples)
SELECT 'm', map('job', 'j', 'instance', toString(number % 3), 'kind', if(number % 2 = 1, 'a', 'b')),
       arrayMap(i -> (toDateTime64(i * 15, 3), toFloat64(number * 100 + i * (number + 1))), range(1, 41))
FROM numbers(6);

SELECT '-- instant';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'm + m', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'max by (instance, w) (label_replace(m, "w", "$1", "instance", "(.*)")) or label_join(m, "w", "/", "instance")', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'topk(2, m) + topk(2, m)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'm{kind="a"} and m{kind="a"}', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'scalar(sum(m)) + scalar(sum(m))', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'vector(1) + vector(1)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'abs(vector(time())) + abs(vector(time()))', 300) ORDER BY ALL;

SELECT '-- range';
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'rate(m[1m]) + rate(m[1m])', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'm + m * m', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'm @ 300 + m @ 300', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max_over_time(m[3m:1m]) - max_over_time(m[3m:1m])', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'm unless m', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, '(m{kind="a"} or m) + m{kind="a"}', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'vector(1) + vector(1)', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'abs(vector(time())) + abs(vector(time()))', 120, 600, 60) ORDER BY ALL;

SELECT '-- scalars and subtrees inside scalar expressions are not shared, the other occurrences still are';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'sum(clamp_max(m, scalar(max(m)))) + max(m)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'topk(scalar(count(m)) - 4, m)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'quantile(scalar(count(m)) / 10, m)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'topk(scalar(sum(m + m)), m - m) + clamp_max(m, scalar(sum(m)))', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'clamp_max(m, scalar(sum(m))) + topk(scalar(sum(m + m)), m - m)', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'topk(2, m) + m', 300) ORDER BY ALL;
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'clamp_max(m, scalar(sum(m))) + clamp_max(m, scalar(sum(m)))', 300) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'scalar(sum(m)) + scalar(sum(m))', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'sum(clamp_max(m, scalar(max(m)))) + max(m)', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'topk(scalar(count(m)) - 4, m)', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'topk(scalar(sum(m + m)), m - m) + clamp_max(m, scalar(sum(m)))', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'topk(2, m) + m', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'clamp_max(m, scalar(sum(m))) + clamp_max(m, scalar(sum(m)))', 120, 600, 60) ORDER BY ALL;

SELECT '-- different evaluation ranges are not shared';
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max_over_time(rate(m[1m])[3m:1m]) - rate(m[1m])', 120, 600, 60) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'm - m offset 1m', 120, 600, 60) ORDER BY ALL;

SELECT '-- different subtrees with the same shape are not shared';
SELECT * FROM prometheusQuery(ts_repeated_subtrees, 'sum(abs(m{kind="a"})) - sum(abs(m{kind="b"}))', 300) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'sum(max_over_time(m{kind="a"}[1m])) - sum(max_over_time(m{kind="b"}[1m]))', 120, 600, 60) ORDER BY ALL;

SELECT '-- a range function leaves `__name__` to an aggregation above it, but a shared one has no `__name__` elsewhere';
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max by (kind) (rate(m[1m])) or rate(m[1m])', 120, 600, 240) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'rate(m[1m]) or max by (kind) (rate(m[1m]))', 120, 600, 240) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max by (kind) (rate(m[1m])) or topk(1, rate(m[1m])) or rate(m[1m])', 120, 600, 240) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max by (kind) (rate(m[1m] @ 300)) or rate(m[1m] @ 300)', 120, 600, 240) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max by (kind) (rate(m[1m])) / on (kind) min by (kind) (rate(m[1m]))', 120, 600, 240) ORDER BY ALL;
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'max by (kind) (last_over_time(m[1m])) or last_over_time(m[1m])', 120, 600, 240) ORDER BY ALL;

SELECT '-- inside an IN set built at runtime';
SELECT number FROM numbers(1000) WHERE number IN (SELECT toUInt64(value) FROM prometheusQuery(ts_repeated_subtrees, 'm{instance="0"} + m{instance="0"}', 300)) ORDER BY ALL;

SELECT '-- without materialized CTEs';
-- the analyzer warns that MATERIALIZED is ignored with the setting disabled
SET send_logs_level = 'error';
SELECT * FROM prometheusQueryRange(ts_repeated_subtrees, 'rate(m[1m]) + rate(m[1m])', 120, 600, 60) ORDER BY ALL SETTINGS enable_materialized_cte = 0;
SET send_logs_level = 'warning';

DROP TABLE ts_repeated_subtrees;
