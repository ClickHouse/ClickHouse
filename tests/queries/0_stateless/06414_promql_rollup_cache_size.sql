-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_profile_events = 1;

CREATE TABLE ts_size ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0, rollup_cache_size_bytes = 0;
INSERT INTO ts_size (metric_name, tags, samples) VALUES ('cpu', {'job':'a'}, [(100, 2.), (110, 3.)]);

-- A disabled table bypasses lookup even when the query enables caching.
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_1';

ALTER TABLE ts_size MODIFY SETTING rollup_cache_size_bytes = 1048576;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_2';

-- Resizing the tags cache leaves the rollup cache warm.
ALTER TABLE ts_size MODIFY SETTING tags_deduplication_cache_size_bytes = 0;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_3';

-- Shrinking below the size of one block discards the old result and skips the new write.
ALTER TABLE ts_size MODIFY SETTING rollup_cache_size_bytes = 1;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_4';

ALTER TABLE ts_size RESET SETTING rollup_cache_size_bytes;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_5';

ALTER TABLE ts_size MODIFY SETTING rollup_cache_size_bytes = 0;
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(ts_size, 'sum_over_time(cpu[10s])', 100, 110, 10)
SETTINGS log_comment = 'rollup_size_6';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TimeSeriesRollupCacheMisses'], ProfileEvents['TimeSeriesRollupCacheFullHits'],
    ProfileEvents['TimeSeriesRollupCacheWrites'], ProfileEvents['TimeSeriesRollupCacheWriteOverflows']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND startsWith(log_comment, 'rollup_size_')
ORDER BY log_comment;

-- Copying into an older schema drops the setting to keep the definition readable on older servers.
CREATE TABLE ts_size_copy AS ts_size SETTINGS version = 16;
ALTER TABLE ts_size_copy MODIFY SETTING rollup_cache_size_bytes = 1024; -- { serverError INVALID_SETTING_VALUE }
DROP TABLE ts_size_copy;
DROP TABLE ts_size;
