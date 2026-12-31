-- Tags: no-parallel, no-fasttest, no-parallel-replicas, no-random-detach
-- no-random-detach: checks the vector similarity index cache, which is dropped on attach
-- Cache clears affect other tests. Parallel replicas can add extra cache lookups.

DROP TABLE IF EXISTS vs_cache_two_idx;
DROP TABLE IF EXISTS vs_cache_memory;
DROP TABLE IF EXISTS vs_cache_plain;
DROP TABLE IF EXISTS vs_cache_minmax;

SELECT formatQueryFromJSON(parseQueryToJSON('SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE ON CLUSTER c FOR TABLE db.t INDEX `idx-a`'));

CREATE TABLE vs_cache_two_idx
(
    id Int32,
    vec_a Array(Float32),
    vec_b Array(Float32),
    INDEX `idx-a` vec_a TYPE vector_similarity('hnsw', 'L2Distance', 2),
    INDEX idx_b vec_b TYPE vector_similarity('hnsw', 'L2Distance', 2)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO vs_cache_two_idx VALUES (0, [1.0, 0.0], [0.0, 1.0]), (1, [1.1, 0.0], [0.0, 1.1]);

SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_two_idx INDEX `idx-a`;
SELECT id FROM vs_cache_two_idx ORDER BY L2Distance(vec_a, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05569 single a';
SELECT id FROM vs_cache_two_idx ORDER BY L2Distance(vec_b, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05569 single b';

SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE {CLICKHOUSE_DATABASE:Identifier}.vs_cache_two_idx;
SELECT id FROM vs_cache_two_idx ORDER BY L2Distance(vec_a, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05569 all a';
SELECT id FROM vs_cache_two_idx ORDER BY L2Distance(vec_b, [0.0, 2.0]) LIMIT 1 FORMAT Null SETTINGS log_comment = '05569 all b';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['VectorSimilarityIndexCacheHits'], ProfileEvents['VectorSimilarityIndexCacheMisses']
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND startsWith(log_comment, '05569 ')
ORDER BY log_comment;

CREATE TABLE vs_cache_memory (id Int32) ENGINE = Memory;
CREATE TABLE vs_cache_plain (id Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE vs_cache_minmax (id Int32, INDEX idx id TYPE minmax) ENGINE = MergeTree ORDER BY id;

SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE; -- { clientError SYNTAX_ERROR }
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_two_idx INDEX; -- { clientError SYNTAX_ERROR }
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_memory; -- { serverError BAD_ARGUMENTS }
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_plain; -- { serverError BAD_ARGUMENTS }
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_two_idx INDEX missing; -- { serverError BAD_ARGUMENTS }
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_cache_minmax INDEX idx; -- { serverError BAD_ARGUMENTS }

DROP TABLE vs_cache_two_idx SYNC;
DROP TABLE vs_cache_memory;
DROP TABLE vs_cache_plain;
DROP TABLE vs_cache_minmax;
