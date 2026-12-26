-- Tags: no-parallel, no-fasttest, no-random-detach
-- Tag no-random-detach: measures the vector similarity index cache, which is cleared for a reattached table
-- Measure the server-wide cache with one worker so no other loads are in flight.

SET max_threads = 1;
SET max_insert_threads = 1;

DROP TABLE IF EXISTS vs_prewarm_probe;
DROP TABLE IF EXISTS vs_prewarm_granules;
DROP TABLE IF EXISTS vs_prewarm_parts;

CREATE TABLE vs_prewarm_probe
(
    id UInt64,
    vec Array(Float32),
    INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO vs_prewarm_probe VALUES (0, [0.0, 0.0]);
SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_prewarm_probe;

-- Size the input from a single granule so it exceeds the prewarm threshold.
CREATE TABLE vs_prewarm_granules AS vs_prewarm_probe;
INSERT INTO vs_prewarm_granules
SELECT number, [toFloat32(number), 0.0]
FROM numbers(assumeNotNull(toUInt64(ceil(
    (SELECT toUInt64(value) FROM system.server_settings WHERE name = 'vector_similarity_index_cache_size')
    * (SELECT toFloat64(value) FROM system.server_settings WHERE name = 'vector_similarity_index_cache_prewarm_ratio')
    / (SELECT value FROM system.metrics WHERE metric = 'VectorSimilarityIndexCacheBytes'))) + 2));

CREATE TABLE vs_prewarm_parts AS vs_prewarm_probe
ENGINE = MergeTree PARTITION BY id ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO vs_prewarm_parts SELECT * FROM vs_prewarm_granules SETTINGS max_partitions_per_insert_block = 0;

SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
SET log_comment = '05832 one part';
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_prewarm_granules;
SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
SET log_comment = '05832 many parts';
SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE vs_prewarm_parts;
SET log_comment = '';

-- Misses count all loads, including granules evicted before the command returns.
SYSTEM FLUSH LOGS query_log;
WITH ProfileEvents['VectorSimilarityIndexCacheMisses'] AS misses
SELECT log_comment, misses = (SELECT count() - 2 FROM vs_prewarm_granules)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND startsWith(log_comment, '05832 ')
    AND query LIKE '%PREWARM VECTOR SIMILARITY INDEX CACHE%'
ORDER BY log_comment;

DROP TABLE vs_prewarm_probe SYNC;
DROP TABLE vs_prewarm_granules SYNC;
DROP TABLE vs_prewarm_parts SYNC;
SYSTEM DROP VECTOR SIMILARITY INDEX CACHE;
