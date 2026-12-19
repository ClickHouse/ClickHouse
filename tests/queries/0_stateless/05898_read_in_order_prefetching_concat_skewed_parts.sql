-- Tags: no-random-settings, no-random-merge-tree-settings

-- A read in order concatenates the streams of one part (`PrefetchingConcat`) only when that splits
-- at least one part and takes no read-side parallelism away from any part. Per-part splitting
-- reserves a stream for every part, so with one large part next to tiny ones the large part would
-- get only the streams the tiny parts leave over, and its reading, decompression and `PREWHERE`
-- would run on fewer threads than the distribute-by-streams loop gives it. Then the read must keep
-- dividing the marks evenly among the streams.

DROP TABLE IF EXISTS t_prefetching_concat_skewed;
CREATE TABLE t_prefetching_concat_skewed (key UInt64, part UInt8, value String)
ENGINE = MergeTree PARTITION BY part ORDER BY key
SETTINGS index_granularity = 1024;

-- One large part and six parts of a single granule.
INSERT INTO t_prefetching_concat_skewed SELECT number, 0, toString(number) FROM numbers(200000);
INSERT INTO t_prefetching_concat_skewed SELECT number, 1 + number % 6, toString(number) FROM numbers(600);
OPTIMIZE TABLE t_prefetching_concat_skewed FINAL;

SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't_prefetching_concat_skewed' AND active;

-- 7 streams: as many as parts, so no part can be split.
-- 8 streams: the part count just below the stream budget, the large part would get two streams.
-- 16 streams: the large part would get ten streams instead of fifteen.
-- In every case `PrefetchingConcat` is not used, the large part is read by at least
-- `max_threads - 1` sources besides the six sources of the tiny parts, and the result is sorted.

SELECT 'skewed_7_streams_prefetching_concat';
SELECT count() FROM (
    EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
    PREWHERE value LIKE '%5%'
    ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 7, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
) WHERE explain LIKE '%PrefetchingConcat%';

SELECT 'skewed_7_streams_sources';
SELECT sum(streams) >= 6 + 6 FROM (
    SELECT
        if(match(explain, 'MergeTreeSelect.*× (\\d+)'),
           toUInt32(extract(explain, 'MergeTreeSelect.*× (\\d+)')),
           1) AS streams
    FROM (
        EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
        PREWHERE value LIKE '%5%'
        ORDER BY key
        SETTINGS enable_parallel_replicas = 0, max_threads = 7, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
    )
    WHERE explain LIKE '%MergeTreeSelect%'
);

SELECT 'skewed_7_streams_correctness';
SELECT count(), groupArray(key) = arraySort(groupArray(key)) FROM (
    SELECT key FROM t_prefetching_concat_skewed PREWHERE value LIKE '%5%' ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 7, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
);

SELECT 'skewed_8_streams_prefetching_concat';
SELECT count() FROM (
    EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
    PREWHERE value LIKE '%5%'
    ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
) WHERE explain LIKE '%PrefetchingConcat%';

SELECT 'skewed_8_streams_sources';
SELECT sum(streams) >= 7 + 6 FROM (
    SELECT
        if(match(explain, 'MergeTreeSelect.*× (\\d+)'),
           toUInt32(extract(explain, 'MergeTreeSelect.*× (\\d+)')),
           1) AS streams
    FROM (
        EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
        PREWHERE value LIKE '%5%'
        ORDER BY key
        SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
    )
    WHERE explain LIKE '%MergeTreeSelect%'
);

SELECT 'skewed_8_streams_correctness';
SELECT count(), groupArray(key) = arraySort(groupArray(key)) FROM (
    SELECT key FROM t_prefetching_concat_skewed PREWHERE value LIKE '%5%' ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
);

SELECT 'skewed_16_streams_prefetching_concat';
SELECT count() FROM (
    EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
    PREWHERE value LIKE '%5%'
    ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 16, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
) WHERE explain LIKE '%PrefetchingConcat%';

SELECT 'skewed_16_streams_sources';
SELECT sum(streams) >= 15 + 6 FROM (
    SELECT
        if(match(explain, 'MergeTreeSelect.*× (\\d+)'),
           toUInt32(extract(explain, 'MergeTreeSelect.*× (\\d+)')),
           1) AS streams
    FROM (
        EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_skewed
        PREWHERE value LIKE '%5%'
        ORDER BY key
        SETTINGS enable_parallel_replicas = 0, max_threads = 16, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
    )
    WHERE explain LIKE '%MergeTreeSelect%'
);

SELECT 'skewed_16_streams_correctness';
SELECT count(), groupArray(key) = arraySort(groupArray(key)) FROM (
    SELECT key FROM t_prefetching_concat_skewed PREWHERE value LIKE '%5%' ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 16, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
);

DROP TABLE t_prefetching_concat_skewed;

-- Parts of similar sizes keep their share of the streams, so their streams are concatenated.
DROP TABLE IF EXISTS t_prefetching_concat_balanced;
CREATE TABLE t_prefetching_concat_balanced (key UInt64, part UInt8, value String)
ENGINE = MergeTree PARTITION BY part ORDER BY key
SETTINGS index_granularity = 1024;
INSERT INTO t_prefetching_concat_balanced SELECT number, number % 2, toString(number) FROM numbers(200000);
OPTIMIZE TABLE t_prefetching_concat_balanced FINAL;

SELECT 'balanced_8_streams_prefetching_concat';
SELECT count() FROM (
    EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_balanced
    PREWHERE value LIKE '%5%'
    ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
) WHERE explain LIKE '%PrefetchingConcat%';

SELECT 'balanced_8_streams_sources';
SELECT sum(streams) > 7 FROM (
    SELECT
        if(match(explain, 'MergeTreeSelect.*× (\\d+)'),
           toUInt32(extract(explain, 'MergeTreeSelect.*× (\\d+)')),
           1) AS streams
    FROM (
        EXPLAIN PIPELINE SELECT key FROM t_prefetching_concat_balanced
        PREWHERE value LIKE '%5%'
        ORDER BY key
        SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
    )
    WHERE explain LIKE '%MergeTreeSelect%'
);

SELECT 'balanced_8_streams_correctness';
SELECT count(), groupArray(key) = arraySort(groupArray(key)) FROM (
    SELECT key FROM t_prefetching_concat_balanced PREWHERE value LIKE '%5%' ORDER BY key
    SETTINGS enable_parallel_replicas = 0, max_threads = 8, optimize_read_in_order = 1,
             merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0, merge_tree_min_read_task_size = 2
);

DROP TABLE t_prefetching_concat_balanced;
