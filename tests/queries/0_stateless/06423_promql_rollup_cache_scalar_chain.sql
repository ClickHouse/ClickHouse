-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET max_block_size = 1;

CREATE TABLE ts_chain ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_chain (metric_name, tags, samples) VALUES
    ('m', {'job':'x'}, [(100, 1.), (101, 3.), (103, 7.)]),
    ('m', {'job':'y'}, [(101, 15.), (102, 31.)]);

-- Preserve the order and side of scalar operands across cold and warm reads.
SELECT tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_chain, '16 / (max_over_time(m[1s]) + 1) - 2', 100, 103, 1)
ORDER BY tags;
SELECT tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_chain, '32 - 16 / (-max_over_time(m[1s]) - 1)', 100, 103, 1)
ORDER BY tags;

-- Each modulo duplicates its operands in SQL. A deep chain must share the preceding result.
SELECT tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_chain, 'max_over_time(m[1s]) % +Inf % 41 % 37 % 31 % 29 % 23 % 19 % 17 % 13 % 11 % 7 % 5 % 3', 100, 103, 1)
ORDER BY tags;

-- Cached samples remain unmodified.
SELECT tags['job'], arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_chain, 'max_over_time(m[1s])', 100, 103, 1)
ORDER BY tags;
DROP TABLE ts_chain;
