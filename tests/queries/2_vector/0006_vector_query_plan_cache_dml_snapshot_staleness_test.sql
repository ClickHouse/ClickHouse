-- Tags: no-parallel, no-fasttest
-- no-fasttest: vector search needs the usearch 3rd party library
-- no-parallel: the vector query plan cache and its entries metric are global
--
-- With version checks disabled, a writer with caching disabled must still
-- evict unversioned plans. Both reads miss and the second matches the control.

DROP TABLE IF EXISTS vector_plan_cache_drift_run_state;
DROP TABLE IF EXISTS vector_plan_cache_drift_insert;
DROP TABLE IF EXISTS vector_plan_cache_drift_delete;
DROP TABLE IF EXISTS vector_plan_cache_drift_update;

SET use_query_cache = 0;
SET enable_vector_rewrite = 1;
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET vector_only_cache_query_plan = 0;
SET vector_query_plan_cache_data_version_check = 0;
SET mutations_sync = 1;
SET enable_lightweight_update = 1;

-- Run-scoped start time: assertions only count queries logged after it.
CREATE TABLE vector_plan_cache_drift_run_state (started DateTime64(6)) ENGINE = Memory;
INSERT INTO vector_plan_cache_drift_run_state SELECT now64(6);

CREATE TABLE vector_plan_cache_drift_insert (id UInt32, vector Array(Float32))
ENGINE = MergeTree
ORDER BY id;
INSERT INTO vector_plan_cache_drift_insert
SELECT number, [toFloat32(number), toFloat32(number + 3), toFloat32(number + 1)]
FROM numbers(100);
ALTER TABLE vector_plan_cache_drift_insert
ADD INDEX vec_idx vector TYPE vector_similarity('hnsw', 'L2Distance', 3) GRANULARITY 1;
SYSTEM DROP VECTOR QUERY PLAN CACHE;

SET vector_query_plan_cache = 0;
SELECT '=== I.1 INSERT: cache ON, run BEFORE the mutation (fills the cache) ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_insert';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_insert ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_insert_dml';
INSERT INTO vector_plan_cache_drift_insert VALUES (1000, [10., 13, 11]);
SET log_comment = 'vpc_drift_insert_assert';
SELECT '=== I.2 INSERT: entries after invalidation ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET vector_query_plan_cache = 0;
SELECT '=== I.3 INSERT: cache ON, run AFTER the mutation -> current result ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_insert';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_insert ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_insert_assert';
SELECT '=== I.4 INSERT: entries after the cached run ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET log_comment = 'vpc_drift_insert';
SELECT '=== I.5 INSERT: cache OFF, SAME query AFTER the mutation -> current result ===';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_insert ORDER BY d, id LIMIT 5;

SET log_comment = 'vpc_drift_insert_assert';
SYSTEM FLUSH LOGS;
SELECT '=== I.6 INSERT: cache hits, misses, result cache hits ===',
    sum(ProfileEvents['VectorQueryPlanCacheHits']),
    sum(ProfileEvents['VectorQueryPlanCacheMisses']),
    sum(ProfileEvents['QueryCacheHits'])
FROM system.query_log
WHERE type = 'QueryFinish'
    AND log_comment = 'vpc_drift_insert'
    AND current_database = currentDatabase()
    AND event_time_microseconds > (SELECT started FROM vector_plan_cache_drift_run_state);
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;

CREATE TABLE vector_plan_cache_drift_delete (id UInt32, vector Array(Float32))
ENGINE = MergeTree
ORDER BY id;
INSERT INTO vector_plan_cache_drift_delete
SELECT number, [toFloat32(number), toFloat32(number + 3), toFloat32(number + 1)]
FROM numbers(100);
ALTER TABLE vector_plan_cache_drift_delete
ADD INDEX vec_idx vector TYPE vector_similarity('hnsw', 'L2Distance', 3) GRANULARITY 1;
SYSTEM DROP VECTOR QUERY PLAN CACHE;

SET vector_query_plan_cache = 0;
SELECT '=== D.1 DELETE: cache ON, run BEFORE the mutation (fills the cache) ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_delete';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_delete ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_delete_dml';
DELETE FROM vector_plan_cache_drift_delete WHERE id = 10;
SET log_comment = 'vpc_drift_delete_assert';
SELECT '=== D.2 DELETE: entries after invalidation ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET vector_query_plan_cache = 0;
SELECT '=== D.3 DELETE: cache ON, run AFTER the mutation -> current result ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_delete';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_delete ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_delete_assert';
SELECT '=== D.4 DELETE: entries after the cached run ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET log_comment = 'vpc_drift_delete';
SELECT '=== D.5 DELETE: cache OFF, SAME query AFTER the mutation -> current result ===';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_delete ORDER BY d, id LIMIT 5;

SET log_comment = 'vpc_drift_delete_assert';
SYSTEM FLUSH LOGS;
SELECT '=== D.6 DELETE: cache hits, misses, result cache hits ===',
    sum(ProfileEvents['VectorQueryPlanCacheHits']),
    sum(ProfileEvents['VectorQueryPlanCacheMisses']),
    sum(ProfileEvents['QueryCacheHits'])
FROM system.query_log
WHERE type = 'QueryFinish'
    AND log_comment = 'vpc_drift_delete'
    AND current_database = currentDatabase()
    AND event_time_microseconds > (SELECT started FROM vector_plan_cache_drift_run_state);
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;

CREATE TABLE vector_plan_cache_drift_update (id UInt32, vector Array(Float32))
ENGINE = MergeTree
ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO vector_plan_cache_drift_update
SELECT number, [toFloat32(number), toFloat32(number + 3), toFloat32(number + 1)]
FROM numbers(100);
ALTER TABLE vector_plan_cache_drift_update
ADD INDEX vec_idx vector TYPE vector_similarity('hnsw', 'L2Distance', 3) GRANULARITY 1;
SYSTEM DROP VECTOR QUERY PLAN CACHE;

SET vector_query_plan_cache = 0;
SELECT '=== U.1 UPDATE: cache ON, run BEFORE the mutation (fills the cache) ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_update';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_update ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_update_dml';
UPDATE vector_plan_cache_drift_update SET vector = [50., 53, 51] WHERE id = 10;
SET log_comment = 'vpc_drift_update_assert';
SELECT '=== U.2 UPDATE: entries after invalidation ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET vector_query_plan_cache = 0;
SELECT '=== U.3 UPDATE: cache ON, run AFTER the mutation -> current result ===';
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET log_comment = 'vpc_drift_update';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_update ORDER BY d, id LIMIT 5;

SET vector_query_plan_cache = 0;
SET log_comment = 'vpc_drift_update_assert';
SELECT '=== U.4 UPDATE: entries after the cached run ===', value
FROM system.metrics WHERE metric = 'VectorQueryPlanCacheEntries';

SET log_comment = 'vpc_drift_update';
SELECT '=== U.5 UPDATE: cache OFF, SAME query AFTER the mutation -> current result ===';
SELECT id, L2Distance(vector, [10., 13, 11]) AS d
FROM vector_plan_cache_drift_update ORDER BY d, id LIMIT 5;

SET log_comment = 'vpc_drift_update_assert';
SYSTEM FLUSH LOGS;
SELECT '=== U.6 UPDATE: cache hits, misses, result cache hits ===',
    sum(ProfileEvents['VectorQueryPlanCacheHits']),
    sum(ProfileEvents['VectorQueryPlanCacheMisses']),
    sum(ProfileEvents['QueryCacheHits'])
FROM system.query_log
WHERE type = 'QueryFinish'
    AND log_comment = 'vpc_drift_update'
    AND current_database = currentDatabase()
    AND event_time_microseconds > (SELECT started FROM vector_plan_cache_drift_run_state);
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;

-- Cleanup.
DROP TABLE IF EXISTS vector_plan_cache_drift_insert;
DROP TABLE IF EXISTS vector_plan_cache_drift_delete;
DROP TABLE IF EXISTS vector_plan_cache_drift_update;
DROP TABLE vector_plan_cache_drift_run_state;

SYSTEM DROP VECTOR QUERY PLAN CACHE;
