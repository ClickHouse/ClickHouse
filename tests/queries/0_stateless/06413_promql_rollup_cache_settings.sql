-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET time_series_prefer_recent_samples_table = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_key ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 2147483647;
INSERT INTO ts_key (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(1700000000, 2.), (1700000001, 3.)]);

SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_key, 'sum_over_time(cpu[2s])', 1700000000, 1700000001, 1)
SETTINGS max_threads = 1, max_block_size = 1, log_comment = 'rollup_key_1';

-- Execution settings and read-ahead do not change the values on the grid.
SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_key, 'sum_over_time(cpu[2s])', 1700000000, 1700000001, 1)
SETTINGS max_threads = 2, max_block_size = 256, time_series_rollup_cache_read_ahead_steps = 0, log_comment = 'rollup_key_2';

-- Switching the samples table requires a separate entry.
SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_key, 'sum_over_time(cpu[2s])', 1700000000, 1700000001, 1)
SETTINGS time_series_prefer_recent_samples_table = 0, log_comment = 'rollup_key_3';

-- A potentially incomplete aggregation must bypass the cache.
SELECT arrayMap(p -> p.2, samples)
FROM prometheusQueryRange(ts_key, 'sum_over_time(cpu[2s])', 1700000000, 1700000001, 1)
SETTINGS max_rows_to_group_by = 10, group_by_overflow_mode = 'any', log_comment = 'rollup_key_4';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'rollup_key_')
ORDER BY log_comment;

DROP TABLE ts_key;
