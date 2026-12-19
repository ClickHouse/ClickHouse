-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings
-- no-fasttest: needs S3

-- A Compact part written in stripes is read with a buffer per column. Each buffer must stop at the end of its column
-- in a stripe: if it were bounded at the end of the read task, it would read through the other columns between the
-- stripes of its column (the gaps are below `remote_read_min_bytes_for_seek`), and every column would read the whole part.

DROP TABLE IF EXISTS t_compact_stripes_subset_s3;
DROP TABLE IF EXISTS t_compact_stripes_subset_s3_tuple;

CREATE TABLE t_compact_stripes_subset_s3 (c1 UInt32 CODEC(LZ4), c2 UInt32 CODEC(LZ4), c3 UInt32 CODEC(LZ4), c4 UInt32 CODEC(LZ4), c5 UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY c1
SETTINGS storage_policy = 's3_no_cache', index_granularity = 512, min_bytes_for_wide_part = '10Gi', min_rows_for_wide_part = 1000000000,
    compact_parts_max_granules_to_buffer = 128, compact_parts_max_bytes_to_buffer = '128Mi', min_bytes_for_full_part_storage = 0,
    auto_statistics_types = '', enable_adaptive_codec_selection = 0;

INSERT INTO t_compact_stripes_subset_s3 SELECT number, number, number, number, number FROM numbers(655360);

SET max_threads = 1, use_uncompressed_cache = 0, use_columns_cache = 0, enable_filesystem_cache = 0,
    use_page_cache_for_object_storage = 0, allow_prefetched_read_pool_for_remote_filesystem = 0,
    remote_filesystem_read_prefetch = 0, remote_read_min_bytes_for_seek = 4194304, merge_tree_compact_parts_min_granules_to_multibuffer_read = 1;

SELECT count() FROM t_compact_stripes_subset_s3 WHERE NOT ignore(c2, c4) SETTINGS remote_filesystem_read_method = 'read', log_comment = '06210_two_read';
SELECT count() FROM t_compact_stripes_subset_s3 WHERE NOT ignore(c2, c4) SETTINGS remote_filesystem_read_method = 'threadpool', log_comment = '06210_two_threadpool';
SELECT count() FROM t_compact_stripes_subset_s3 WHERE NOT ignore(*) SETTINGS remote_filesystem_read_method = 'read', log_comment = '06210_all_read';

-- A read in reverse order reuses the readers for the earlier ranges of the part: the bounds of the streams of the
-- later ranges must not stay.
SELECT sum(c2), sum(c4) FROM (SELECT c2, c4 FROM t_compact_stripes_subset_s3 ORDER BY c1 DESC LIMIT 600000)
SETTINGS remote_filesystem_read_method = 'read', max_block_size = 262144, optimize_read_in_order = 1,
    query_plan_optimize_lazy_materialization = 0, optimize_move_to_prewhere = 0, optimize_use_implicit_projections = 0,
    log_comment = '06210_two_reverse';

-- With substream marks, the mark of the second substream of a column at the start of a stripe is in the middle of the
-- compressed block of the column (the substreams are compressed together): it must not extend the read into the next
-- stripe, over the other columns.
CREATE TABLE t_compact_stripes_subset_s3_tuple (c1 UInt32 CODEC(LZ4), c2 Tuple(a UInt32, b UInt32) CODEC(LZ4), c3 UInt32 CODEC(LZ4), c4 Tuple(a UInt32, b UInt32) CODEC(LZ4), c5 UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY c1
SETTINGS storage_policy = 's3_no_cache', index_granularity = 512, min_bytes_for_wide_part = '10Gi', min_rows_for_wide_part = 1000000000,
    compact_parts_max_granules_to_buffer = 128, compact_parts_max_bytes_to_buffer = '128Mi', min_bytes_for_full_part_storage = 0,
    write_marks_for_substreams_in_compact_parts = 1, compress_per_substream_in_compact_parts = 0,
    auto_statistics_types = '', enable_adaptive_codec_selection = 0;

INSERT INTO t_compact_stripes_subset_s3_tuple SELECT number, (number, number), number, (number, number), number FROM numbers(655360);

SELECT count() FROM t_compact_stripes_subset_s3_tuple WHERE NOT ignore(c2, c4) SETTINGS remote_filesystem_read_method = 'read', log_comment = '06210_tuple_two_read';
SELECT count() FROM t_compact_stripes_subset_s3_tuple WHERE NOT ignore(c2, c4) SETTINGS remote_filesystem_read_method = 'threadpool', log_comment = '06210_tuple_two_threadpool';

SYSTEM FLUSH LOGS query_log;

-- Two of five columns read about 2/5 of the part, all columns read the part once (the rest is the marks).
-- A read in reverse order reads some granules again at the boundaries of the tasks.
SELECT log_comment, ProfileEvents['ReadBufferFromS3Bytes'] < (multiIf(log_comment = '06210_two_reverse', 0.9, log_comment LIKE '%two%', 0.6, 1.2) * (
    SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = 't_compact_stripes_subset_s3' AND active))
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase() AND log_comment IN ('06210_two_read', '06210_two_threadpool', '06210_all_read', '06210_two_reverse')
ORDER BY log_comment;

SELECT log_comment, ProfileEvents['ReadBufferFromS3Bytes'] < 0.6 * (
    SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = 't_compact_stripes_subset_s3_tuple' AND active)
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase() AND log_comment IN ('06210_tuple_two_read', '06210_tuple_two_threadpool')
ORDER BY log_comment;

DROP TABLE t_compact_stripes_subset_s3;
DROP TABLE t_compact_stripes_subset_s3_tuple;
