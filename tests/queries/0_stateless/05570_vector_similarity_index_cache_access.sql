-- Tags: no-parallel, no-fasttest, no-parallel-replicas
-- Cache clears affect other tests. Parallel replicas can add extra cache lookups.

DROP USER IF EXISTS u_05570_vs_cache;
DROP TABLE IF EXISTS vs_cache_05570;
DROP TABLE IF EXISTS default.vs_cache_05570;

CREATE TABLE vs_cache_05570
(
    id Int32,
    vec Array(Float32),
    INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)
)
ENGINE = MergeTree ORDER BY id;

CREATE TABLE default.vs_cache_05570 AS vs_cache_05570;
INSERT INTO vs_cache_05570 VALUES (0, [1.0, 0.0]), (1, [0.0, 1.0]);
INSERT INTO default.vs_cache_05570 SELECT * FROM vs_cache_05570;

CREATE USER u_05570_vs_cache;
GRANT SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE ON vs_cache_05570 TO u_05570_vs_cache;
EXECUTE AS u_05570_vs_cache SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE default.vs_cache_05570; -- { serverError ACCESS_DENIED }
EXECUTE AS u_05570_vs_cache SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_05570;

-- Workers must use the database covered by the initiator's grant.
GRANT CLUSTER ON *.* TO u_05570_vs_cache;
SET distributed_ddl_output_mode = 'none';
SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
EXECUTE AS u_05570_vs_cache SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE ON CLUSTER test_shard_localhost FOR TABLE default.vs_cache_05570; -- { serverError ACCESS_DENIED }
EXECUTE AS u_05570_vs_cache SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE ON CLUSTER test_shard_localhost FOR TABLE vs_cache_05570;

SELECT id FROM vs_cache_05570 ORDER BY L2Distance(vec, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05570 current';
SELECT id FROM default.vs_cache_05570 ORDER BY L2Distance(vec, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05570 default';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['VectorSimilarityIndexCacheHits'], ProfileEvents['VectorSimilarityIndexCacheMisses']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND startsWith(log_comment, '05570 ')
ORDER BY log_comment;

DROP USER u_05570_vs_cache;
DROP TABLE vs_cache_05570 SYNC;
DROP TABLE default.vs_cache_05570 SYNC;
