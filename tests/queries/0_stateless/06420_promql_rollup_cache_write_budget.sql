-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_budget ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, rollup_cache_size_bytes = 1048576;
INSERT INTO ts_budget (metric_name, tags, samples)
SELECT 'm', map('id', toString(number)), arrayMap(i -> (1024 + i, toFloat64(i)), range(1024)) FROM numbers(100);

-- Both readers of this table share the write budget. Each can fit six blocks on its own.
SELECT sum(n) FROM
(
    SELECT length(samples) AS n FROM prometheusQueryRange(ts_budget, 'max_over_time(m[1s])', 1024, 1791, 1)
    UNION ALL
    SELECT length(samples) AS n FROM prometheusQueryRange(ts_budget, 'min_over_time(m[1s])', 1024, 1791, 1)
)
SETTINGS log_comment = 'ts_budget_shared', max_threads = 1, max_block_size = 128;

-- Read back the whole range. No partially buffered series may be published.
SELECT count(), sum(length(samples)), sum(arraySum(p -> p.2, samples))
FROM prometheusQueryRange(ts_budget, 'max_over_time(m[1s])', 1024, 2047, 1);

-- A new query starts with a fresh budget.
SELECT sum(length(samples)) FROM prometheusQueryRange(ts_budget, 'avg_over_time(m[1s])', 1024, 1279, 1)
SETTINGS log_comment = 'ts_budget_next';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheWrittenBlocks'] > 0,
    ProfileEvents['TimeSeriesRollupCacheWrittenPoints'] * 8 <= 1048576,
    ProfileEvents['TimeSeriesRollupCacheWriteOverflows'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'ts_budget_')
ORDER BY log_comment
SETTINGS max_block_size = 65536, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE ts_budget;
