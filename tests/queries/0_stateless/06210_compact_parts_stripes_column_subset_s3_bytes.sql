-- Tags: no-fasttest, no-random-settings, no-random-merge-tree-settings
-- no-fasttest: needs S3

-- A Compact part written in stripes is read with a buffer per column. Each buffer must stop at the end of its column
-- in a stripe: if it were bounded at the end of the read task, it would read through the other columns between the
-- stripes of its column (the gaps are below `remote_read_min_bytes_for_seek`), and every column would read the whole part.

DROP TABLE IF EXISTS t_compact_stripes_subset_s3;

CREATE TABLE t_compact_stripes_subset_s3 (c1 UInt32 CODEC(LZ4), c2 UInt32 CODEC(LZ4), c3 UInt32 CODEC(LZ4), c4 UInt32 CODEC(LZ4), c5 UInt32 CODEC(LZ4))
ENGINE = MergeTree ORDER BY tuple()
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

SYSTEM FLUSH LOGS query_log;

-- Two of five columns read about 2/5 of the part, all columns read the part once (the rest is the marks).
SELECT log_comment, ProfileEvents['ReadBufferFromS3Bytes'] < (if(log_comment LIKE '%two%', 0.6, 1.2) * (
    SELECT sum(bytes_on_disk) FROM system.parts WHERE database = currentDatabase() AND table = 't_compact_stripes_subset_s3' AND active))
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase() AND log_comment LIKE '06210_%'
ORDER BY log_comment;

DROP TABLE t_compact_stripes_subset_s3;
