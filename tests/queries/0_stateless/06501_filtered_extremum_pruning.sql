-- Tags: no-parallel-replicas, no-fasttest, no-parallel
-- Other tests can clear the query condition cache between the two reads.
-- Uses system.query_log to check actual MergeTree reads.
DROP TABLE IF EXISTS filtered_extrema;
CREATE TABLE filtered_extrema
(
    k UInt64,
    v UInt64,
    flag UInt32,
    event LowCardinality(String),
    INDEX v_idx v TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;

INSERT INTO filtered_extrema SELECT number, 200000 - number, number % 3 = 1, if(number % 3 = 1, 'hit', 'miss') FROM numbers(200000);

SET max_rows_to_read = 0;
SET max_threads = 1, max_block_size = 1024, use_skip_indexes_for_top_k = 1, use_skip_indexes_on_data_read = 1;
SET use_query_condition_cache = 0, log_queries = 1, log_queries_probability = 1;

-- The first row has both unfiltered extrema and fails the predicate.
SELECT min(k) FROM filtered_extrema WHERE event = 'hit' SETTINGS log_comment = 'filtered_extrema_pk';
SELECT max(v) FROM filtered_extrema PREWHERE event = 'hit' SETTINGS log_comment = 'filtered_extrema_idx';
SELECT max(k) FROM filtered_extrema WHERE flag = 1;
SELECT min(v) FROM filtered_extrema WHERE flag = 1;
SELECT min(v) FROM filtered_extrema WHERE flag = 2;

-- The other aggregate or groups still need the rest of the table.
SELECT min(k), count() FROM filtered_extrema WHERE flag = 1;
SELECT k % 2, min(k) FROM filtered_extrema WHERE flag = 1 GROUP BY k % 2 ORDER BY k % 2;
SELECT min(200000 - k) FROM filtered_extrema WHERE flag = 1;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows < 100000
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment IN ('filtered_extrema_pk', 'filtered_extrema_idx')
ORDER BY log_comment, event_time_microseconds DESC
LIMIT 1 BY log_comment;

-- A warm predicate cache must stay usable, without leaking a threshold to count() or max().
SET use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1;
SELECT count() FROM filtered_extrema PREWHERE flag = 1;
SELECT min(k) FROM filtered_extrema PREWHERE flag = 1 SETTINGS log_comment = 'filtered_extrema_cached';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryConditionCacheHits'] > 0
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = 'filtered_extrema_cached'
ORDER BY event_time_microseconds DESC LIMIT 1;

SET optimize_move_to_prewhere = 0;
SELECT min(k) FROM filtered_extrema WHERE flag = 1;
SELECT count() FROM filtered_extrema WHERE flag = 1;
SELECT max(k) FROM filtered_extrema WHERE flag = 1;

DROP TABLE filtered_extrema;

-- The running threshold must not hide the read from aggregate projection selection.
DROP TABLE IF EXISTS filtered_extrema_proj;
CREATE TABLE filtered_extrema_proj
(
    g UInt8,
    k UInt64,
    PROJECTION agg (SELECT g, min(k), max(k) GROUP BY g)
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO filtered_extrema_proj SELECT number % 100, number FROM numbers(200000);
SELECT max(k) FROM filtered_extrema_proj WHERE g = 7
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_move_to_prewhere = 1;
DROP TABLE filtered_extrema_proj;

-- Start cold. The first half has no matches, while the second half contains matches
-- that a running minmax threshold can skip. Only the former may be cached for count().
DROP TABLE IF EXISTS filtered_extrema_cache;
CREATE TABLE filtered_extrema_cache
(
    k UInt64,
    v UInt64,
    flag UInt32,
    INDEX v_idx v TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO filtered_extrema_cache SELECT number, number, number >= 524288 FROM numbers(1048576);

SET max_threads = 4, optimize_move_to_prewhere = 1, enable_parallel_replicas = 0;
SELECT min(v) FROM filtered_extrema_cache PREWHERE flag = 1;
SELECT min(v) FROM filtered_extrema_cache PREWHERE flag = 1 SETTINGS log_comment = 'filtered_extrema_repeat';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryConditionCacheHits'] > 0, read_rows <= 524288
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = 'filtered_extrema_repeat'
ORDER BY event_time_microseconds DESC LIMIT 1;

SELECT count() FROM filtered_extrema_cache PREWHERE flag = 1;
SELECT max(v) FROM filtered_extrema_cache PREWHERE flag = 1;
DROP TABLE filtered_extrema_cache;

-- The projection removes every matching row before PREWHERE, but the plain count still needs them.
DROP TABLE IF EXISTS filtered_extrema_bitmap;
CREATE TABLE filtered_extrema_bitmap
(
    k UInt64, ts DateTime, s String, region String,
    INDEX ts_mm ts TYPE minmax GRANULARITY 1,
    PROJECTION region_proj (SELECT _part_offset ORDER BY region)
)
ENGINE = MergeTree ORDER BY k;
INSERT INTO filtered_extrema_bitmap SELECT number, toDateTime(number), if(number % 64 < 8, 'b', 'a'), if(number % 64 < 8, 'x', 'y')
FROM numbers(2000000);
OPTIMIZE TABLE filtered_extrema_bitmap FINAL;
SET optimize_use_projection_filtering = 1;
SELECT toUInt32(min(ts)) FROM filtered_extrema_bitmap PREWHERE s = 'a' WHERE region = 'x';
SELECT count() FROM filtered_extrema_bitmap WHERE s = 'a';
DROP TABLE filtered_extrema_bitmap;
