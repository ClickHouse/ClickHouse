-- Tags: no-fasttest, no-ordinary-database, no-parallel, no-parallel-replicas, no-random-detach
-- no-parallel: Vector index cache should not be touched by another test
-- no-parallel-replicas: EXPLAIN plan stability
-- Tag no-random-detach: the test expects `VectorSimilarityIndexCacheBytes` > 0 after the search on `tab`, but the
--   `DETACH` before the next query destroys the parts, which drops their entries from the vector similarity index
--   cache: `Zero`
-- Verify that vector similarity index cache is cleared when table with vector index is dropped.
SET explain_query_plan_default = 'legacy';

SET parallel_replicas_local_plan = 1; -- this setting is randomized, set it explicitly to force local plan for parallel replicas
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 100; -- CI may inject 1; LIMIT 3 would exceed it and skip lazy materialization

DROP TABLE IF EXISTS tab;

SYSTEM CLEAR VECTOR SIMILARITY INDEX CACHE;

CREATE TABLE tab(id Int32, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;
INSERT INTO tab VALUES (0, [1.0, 0.0]), (1, [1.1, 0.0]), (2, [1.2, 0.0]), (3, [1.3, 0.0]), (4, [1.4, 0.0]), (5, [0.0, 2.0]), (6, [0.0, 2.1]), (7, [0.0, 2.2]), (8, [0.0, 2.3]), (9, [0.0, 2.4]);

-- Make sure vector index is loaded and used
WITH [0.0, 2.0] AS reference_vec
SELECT id
FROM tab
ORDER BY L2Distance(vec, reference_vec)
LIMIT 3;

EXPLAIN indexes = 1
WITH [0.0, 2.0] AS reference_vec
SELECT id, vec, L2Distance(vec, reference_vec)
FROM tab
ORDER BY L2Distance(vec, reference_vec)
LIMIT 3;

-- Make sure vector index cache is utilized.
SELECT name, IF(value > 0, 'Good', 'Zero') FROM system.metrics where name like '%VectorSimilarityIndexCacheBytes%';

-- SYNC is important to drop the table/parts/caches immediately
DROP TABLE tab SYNC;

-- Should be 0
SELECT name, value FROM system.metrics where name like '%VectorSimilarityIndexCacheBytes%';

-- ALTER TABLE ... DROP INDEX <vector index> and MERGE PARTS will also clear
-- any corresponding loaded granules in the vector index cache. These happen
-- in the background as mutations and unused parts are deleted after "old_parts_lifetime"
