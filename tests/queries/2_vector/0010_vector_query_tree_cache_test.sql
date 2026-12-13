-- Tags: no-parallel
-- no-parallel: the query plan cache and its counters are global
--
-- The query plan cache has a fallback level: the analyzed query tree. When a cached `QueryPlan`
-- cannot be reused (a table changed since it was planned, a step that cannot be cloned, a constant
-- that cannot be bound back into it), execution falls back to a cloned `QueryTreeNode`, rebinds the
-- literals, re-resolves the tables against the current snapshot and re-plans. That still skips
-- identifier resolution and type deduction, but never reuses a stale data view.
--
-- `vector_only_cache_query_plan = 1` uses that level exclusively.
--
-- Every case runs the same SQL twice with the same `log_comment`, then compares the cached output
-- against the same query with the cache off, so a wrong reuse shows up as a row difference rather
-- than only as a counter.

DROP TABLE IF EXISTS tree_cache_run_state;
DROP TABLE IF EXISTS tree_cache_vec;

SET use_query_cache = 0;
SET enable_vector_rewrite = 1;
SET vector_query_plan_cache = 1;
SET vector_query_plan_cache_only_vector = 1;
SET vector_query_plan_cache_min_query_duration = 0;
SET vector_query_plan_cache_data_version_check = 1;

CREATE TABLE tree_cache_run_state (started DateTime64(6)) ENGINE = Memory;
INSERT INTO tree_cache_run_state SELECT now64(6);

CREATE TABLE tree_cache_vec
(
    id UInt64,
    vec Array(Float32),
    CATEGORY String,
    VALUE Int32,
    INDEX vidx vec TYPE vector_similarity('hnsw', 'L2Distance', 8) GRANULARITY 100000000
) ENGINE = MergeTree ORDER BY id;

INSERT INTO tree_cache_vec
SELECT
    number,
    arrayMap(i -> toFloat32((number + i) % 100) / 10.0, range(8)) AS vec,
    concat('cat', toString(number % 3)),
    toInt32(number)
FROM numbers(500);

-- C1: reference vector varies, plan level on. The shape is cached once and hit with a different
-- vector, so the plan (and the fallback tree) must be rebound, not replayed with the old vector.
SYSTEM DROP VECTOR QUERY PLAN CACHE;
SET log_comment = 'tree_cache_c1';
SET vector_only_cache_query_plan = 0;
SELECT id FROM tree_cache_vec ORDER BY L2Distance(vec, [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]) LIMIT 3;
SELECT id FROM tree_cache_vec ORDER BY L2Distance(vec, [9.1, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7, 9.8]) LIMIT 3;
SELECT id FROM tree_cache_vec ORDER BY L2Distance(vec, [9.1, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7, 9.8]) LIMIT 3;

SET vector_query_plan_cache = 0;
SELECT id FROM tree_cache_vec ORDER BY L2Distance(vec, [9.1, 9.2, 9.3, 9.4, 9.5, 9.6, 9.7, 9.8]) LIMIT 3;
SET vector_query_plan_cache = 1;

-- C2: the same shape with the plan level off, so only the query tree is stored and reused.
SYSTEM DROP VECTOR QUERY PLAN CACHE;
SET log_comment = 'tree_cache_c2';
SET vector_only_cache_query_plan = 1;
SELECT id, CATEGORY FROM tree_cache_vec WHERE VALUE > 100 ORDER BY L2Distance(vec, [1, 2, 3, 4, 5, 6, 7, 8]) LIMIT 3;
SELECT id, CATEGORY FROM tree_cache_vec WHERE VALUE > 100 ORDER BY L2Distance(vec, [8, 7, 6, 5, 4, 3, 2, 1]) LIMIT 3;
SELECT id, CATEGORY FROM tree_cache_vec WHERE VALUE > 100 ORDER BY L2Distance(vec, [8, 7, 6, 5, 4, 3, 2, 1]) LIMIT 3;

SET vector_only_cache_query_plan = 0;
SET vector_query_plan_cache = 0;
SELECT id, CATEGORY FROM tree_cache_vec WHERE VALUE > 100 ORDER BY L2Distance(vec, [8, 7, 6, 5, 4, 3, 2, 1]) LIMIT 3;
SET vector_query_plan_cache = 1;

-- C3: a DML change between two hits. The plan level must reject the stale snapshot; the fallback
-- tree re-resolves its tables, so the new rows show up either way.
SYSTEM DROP VECTOR QUERY PLAN CACHE;
SET log_comment = 'tree_cache_c3';
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;
INSERT INTO tree_cache_vec SELECT 10000, arrayMap(i -> toFloat32(i), range(8)), 'cat0', 10001;
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;

SET vector_query_plan_cache = 0;
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;
SET vector_query_plan_cache = 1;

DELETE FROM tree_cache_vec WHERE id = 10000;
SET log_comment = 'tree_cache_c3_delete';
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;
SET vector_query_plan_cache = 0;
SELECT count() FROM tree_cache_vec WHERE VALUE > 490;
SET vector_query_plan_cache = 1;

-- C4: scalars are parameterized too, so a hit must rebind them. A change of the *type* of a scalar
-- (5 -> 300 crosses UInt8/UInt16, -1 is signed) must not reuse the frozen tree.
SYSTEM DROP VECTOR QUERY PLAN CACHE;
SET log_comment = 'tree_cache_c4';
SET vector_query_plan_cache_only_vector = 0;
SELECT count() FROM tree_cache_vec WHERE VALUE > 5;
SELECT count() FROM tree_cache_vec WHERE VALUE > 300;
SELECT count() FROM tree_cache_vec WHERE VALUE > 300;
SELECT count() FROM tree_cache_vec WHERE VALUE > -1;
SELECT count() FROM tree_cache_vec WHERE VALUE > -1;
SET vector_query_plan_cache_only_vector = 1;

-- C5: a dropped and recreated table has a new identity, so nothing cached may be reused for it.
SYSTEM DROP VECTOR QUERY PLAN CACHE;
SET log_comment = 'tree_cache_c5';
SELECT count() FROM tree_cache_vec WHERE VALUE > 200;
SELECT count() FROM tree_cache_vec WHERE VALUE > 200;
DROP TABLE tree_cache_vec;
CREATE TABLE tree_cache_vec
(
    id UInt64,
    vec Array(Float32),
    CATEGORY String,
    VALUE Int32,
    INDEX vidx vec TYPE vector_similarity('hnsw', 'L2Distance', 8) GRANULARITY 100000000
) ENGINE = MergeTree ORDER BY id;
INSERT INTO tree_cache_vec SELECT number, arrayMap(i -> toFloat32(i), range(8)), 'cat0', toInt32(number) FROM numbers(100);
SELECT count() FROM tree_cache_vec WHERE VALUE > 200;

SET vector_query_plan_cache = 0;
SELECT count() FROM tree_cache_vec WHERE VALUE > 200;
SET vector_query_plan_cache = 1;

SYSTEM FLUSH LOGS;

SELECT
    log_comment,
    sum(ProfileEvents['VectorQueryPlanCacheHits']) AS plan_hits,
    sum(ProfileEvents['VectorQueryPlanCacheMisses']) AS plan_misses,
    sum(ProfileEvents['VectorQueryTreeCacheHits']) AS tree_hits,
    sum(ProfileEvents['VectorQueryPlanCacheTreeFallbacks']) AS plan_to_tree,
    sum(ProfileEvents['VectorQueryTreeCacheRestoreFailures']) AS restore_failures
FROM system.query_log
WHERE type = 'QueryFinish'
    AND (log_comment LIKE 'tree_cache_c%')
    AND current_database = currentDatabase()
    AND event_time_microseconds > (SELECT started FROM tree_cache_run_state)
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE IF EXISTS tree_cache_vec;
DROP TABLE tree_cache_run_state;

SYSTEM DROP VECTOR QUERY PLAN CACHE;
