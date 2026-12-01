-- Tags: no-parallel, no-random-detach
-- no-random-detach: the internal `ATTACH` before the reload query prewarms the primary index cache again,
-- so the query finds the index in the cache and its `LoadedPrimaryIndex*` profile events are zero.
-- Disable force_primary_key_reverse_order: Tests data skipping index behavior sensitive to sort order
SET force_primary_key_reverse_order = 0;

SET parallel_replicas_local_plan = 1;

DROP TABLE IF EXISTS t_primary_index_cache;

SYSTEM CLEAR PRIMARY INDEX CACHE;

CREATE TABLE t_primary_index_cache (a LowCardinality(String), b LowCardinality(String))
ENGINE = MergeTree ORDER BY (a, b)
SETTINGS use_primary_key_cache = 1, prewarm_primary_key_cache = 1, index_granularity = 8192, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0;

-- Insert will prewarm primary index cache
INSERT INTO t_primary_index_cache SELECT number%10, number%11 FROM numbers(10000);

-- Check cache size
SELECT metric, value FROM system.metrics WHERE metric IN ('PrimaryIndexCacheFiles', 'PrimaryIndexCacheBytes') ORDER BY metric;

SYSTEM CLEAR PRIMARY INDEX CACHE;

-- Check that cache is empty
SELECT metric, value FROM system.metrics WHERE metric IN ('PrimaryIndexCacheFiles', 'PrimaryIndexCacheBytes') ORDER BY metric;

-- Trigger index reload
SELECT max(length(a || b)) FROM t_primary_index_cache WHERE a > '1' AND b < '99' SETTINGS log_comment = '03273_reload_query';

-- Check that cache size is the same as after prewarm
SELECT metric, value FROM system.metrics WHERE metric IN ('PrimaryIndexCacheFiles', 'PrimaryIndexCacheBytes') ORDER BY metric;

SYSTEM FLUSH LOGS query_log;

SELECT
    ProfileEvents['LoadedPrimaryIndexFiles'],
    ProfileEvents['LoadedPrimaryIndexRows'],
    ProfileEvents['LoadedPrimaryIndexBytes']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND log_comment = '03273_reload_query' AND current_database = currentDatabase() AND type = 'QueryFinish'
ORDER BY event_time_microseconds;

DROP TABLE t_primary_index_cache;
