-- Tags: no-parallel
-- no-parallel: looks at server-wide cache, which other tests may clear

-- The table has 300 index granules for GRANULARITY 1 => 10 blocks of the cache (9 full ones and a partial one), 75 index granules for GRANULARITY 4.
-- Each query is run twice: the first run populates the cache, the second run must be served from it.
-- The queries with primary key pruning touch only a part of a block of granules, including the last (partial) block.
-- The queries with use_skip_indexes = 0 check that the results do not depend on the cache.

SET parallel_replicas_local_plan = 1;
SET max_threads = 1;
SET use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt64,
    key UInt64,
    s String,
    t String,
    INDEX idx_key key TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_key_coarse key TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_tokens s TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1,
    INDEX idx_ngrams s TYPE ngrambf_v1(3, 512, 3, 0) GRANULARITY 1,
    INDEX idx_sparse_grams t TYPE sparse_grams(3, 20, 512, 3, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

INSERT INTO tab SELECT number, number * 7919 % 1000, concat('token', toString(number % 997), ' text'), concat('sparse', toString(number % 997), ' text') FROM numbers(4800);

SYSTEM DROP SKIPPING INDEX CACHE;

SELECT count() FROM tab WHERE key = 123;
SELECT count() FROM tab WHERE key = 123;
SELECT count() FROM tab WHERE hasToken(s, 'token5');
SELECT count() FROM tab WHERE hasToken(s, 'token5');
SELECT count() FROM tab WHERE s LIKE '%ken50 %';
SELECT count() FROM tab WHERE s LIKE '%ken50 %';
SELECT count() FROM tab WHERE t LIKE '%arse50 %';
SELECT count() FROM tab WHERE t LIKE '%arse50 %';

SELECT count() FROM tab WHERE id BETWEEN 2000 AND 2100 AND key = 123;
SELECT count() FROM tab WHERE id BETWEEN 4600 AND 4799 AND key = 123;

SELECT count() FROM tab WHERE key = 123 SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasToken(s, 'token5') SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE s LIKE '%ken50 %' SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE t LIKE '%arse50 %' SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE id BETWEEN 2000 AND 2100 AND key = 123 SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE id BETWEEN 4600 AND 4799 AND key = 123 SETTINGS use_skip_indexes = 0;

SYSTEM FLUSH LOGS query_log;

SELECT
    query,
    ProfileEvents['SkippingIndexCacheMisses'] > 0 AS has_misses,
    ProfileEvents['SkippingIndexCacheMisses'] = 0 AND ProfileEvents['SkippingIndexCacheHits'] > 0 AS only_hits
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND query LIKE 'SELECT count() FROM tab WHERE%' AND query NOT LIKE '%use_skip_indexes = 0%'
ORDER BY event_time_microseconds;

DROP TABLE tab;

-- A reader kept between the read tasks of a part creates its stream on the first cache miss. Its first tasks find their
-- granules in the cache, a later task loads the next block: the stream must cover the marks of all tasks so far. Every
-- granule of the index is a compressed block of its own, so a stream bounded by the first tasks cannot read the next block.
CREATE TABLE tab_in_order
(
    id UInt64,
    s String,
    INDEX idx_tokens s TYPE tokenbf_v1(65536, 3, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

INSERT INTO tab_in_order SELECT number, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(12800);

SYSTEM DROP SKIPPING INDEX CACHE;
SET use_query_condition_cache = 0, max_rows_to_read = 0;
-- Loads only the first block of granules into the cache.
SELECT count() FROM tab_in_order WHERE hasToken(s, 'needle') AND id < 640;
-- Under parallel replicas a read in order evaluates the skip indexes per task, with a reader kept between the tasks of a part.
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM tab_in_order WHERE hasToken(s, 'needle') ORDER BY id LIMIT 100)
SETTINGS optimize_read_in_order = 1, use_skip_indexes_on_data_read = 1, use_indexes_refiner_in_read_pools = 0,
    enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_local_plan = 0, parallel_replicas_mark_segment_size = 16;

DROP TABLE tab_in_order;
