-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET explain_query_plan_default = 'legacy';

CREATE TABLE ts_rollup_plan ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_rollup_plan (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(100, 1.), (110, 3.), (120, 7.)]);

SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_rollup_plan, 'sum_over_time(m[10s])', 100, 110, 10);

-- Extending the range merges the missing tail with cached samples before applying arithmetic.
SELECT trim(explain)
FROM (EXPLAIN PLAN SELECT samples FROM prometheusQueryRange(ts_rollup_plan, 'sum_over_time(m[10s]) * 2', 100, 120, 10))
WHERE explain LIKE '%TimeSeriesRollup%';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_rollup_plan, 'sum_over_time(m[10s]) * 2', 100, 120, 10);

-- The cache now covers the whole range and still contains the original values.
SELECT trim(explain)
FROM (EXPLAIN PLAN SELECT samples FROM prometheusQueryRange(ts_rollup_plan, 'sum_over_time(m[10s])', 100, 120, 10))
WHERE explain LIKE '%TimeSeriesRollup%';
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_rollup_plan, 'sum_over_time(m[10s])', 100, 120, 10);

DROP TABLE ts_rollup_plan;
