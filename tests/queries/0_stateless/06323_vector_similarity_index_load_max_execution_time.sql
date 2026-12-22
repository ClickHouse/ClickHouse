-- Tags: no-fasttest, no-parallel, no-parallel-replicas
-- no-fasttest: the fast test build has no vector similarity indexes (built without `usearch`)
-- no-parallel: the query below relies on a global failpoint; a concurrent run of this test would disable it
-- no-parallel-replicas: the cache miss is read from this query's own `query_log` row, and with parallel replicas another replica's query may load the index

-- A query that loads a vector similarity index into the cache stops at `max_execution_time` in the middle of the load.

DROP TABLE IF EXISTS tab;
CREATE TABLE tab (id UInt32, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab SELECT number, [toFloat32(number), 0.0] FROM numbers(15000) SETTINGS max_insert_threads = 1;

-- The load spans several cancellation checks (one per MiB), so the check that stops it is not the first one.
SELECT count(), min(secondary_indices_uncompressed_bytes) > 3 * 1048576 FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active;
SYSTEM DROP VECTOR SIMILARITY INDEX CACHE FOR TABLE tab;

SYSTEM ENABLE FAILPOINT slowdown_vector_similarity_index_load;
SELECT id FROM tab ORDER BY L2Distance(vec, [1.2, 0.0]) LIMIT 3 SETTINGS max_execution_time = 2 FORMAT Null; -- { serverError TIMEOUT_EXCEEDED }
SYSTEM DISABLE FAILPOINT slowdown_vector_similarity_index_load;

-- The stopped load left nothing in the cache: the next search loads the index itself.
SELECT id FROM tab ORDER BY L2Distance(vec, [1.2, 0.0]) LIMIT 3 SETTINGS log_comment = '06323_after_timeout' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['VectorSimilarityIndexCacheMisses'] >= 1 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06323_after_timeout';

DROP TABLE tab;
