-- Tags: no-object-storage
-- Remote reads can be coalesced. Check the bytes read from the local file.
-- A large column between two small ones should not size their read buffer.

SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_compact_selected_columns;

CREATE TABLE t_compact_selected_columns
(
    a UInt64 CODEC(NONE),
    payload FixedString(256) CODEC(NONE),
    b UInt64 CODEC(NONE)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000,
    ratio_of_defaults_for_sparse_serialization = 1,
    compress_per_column_in_compact_parts = 1, index_granularity = 1024, index_granularity_bytes = '10M';

INSERT INTO t_compact_selected_columns
SELECT number, 'x', number + 1 FROM numbers(8192)
SETTINGS max_block_size = 8192, max_insert_block_size = 8192, min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0;

SELECT part_type, marks FROM system.parts
WHERE database = currentDatabase() AND table = 't_compact_selected_columns' AND active;

SET max_threads = 1, local_filesystem_read_method = 'pread', min_bytes_to_use_direct_io = 0,
    min_bytes_to_use_mmap_io = 0, use_uncompressed_cache = 0, use_page_cache_for_local_disks = 0, use_columns_cache = 0;

-- Each selected column takes 8 KiB per granule. The 256 KiB in between should be skipped.
SELECT count(), countIf(b != a + 1) FROM t_compact_selected_columns
SETTINGS max_read_buffer_size_local_fs = 131072, log_comment = '06155_selected_columns';

-- The block header and checksum push the column just over 8 KiB. Two full 8 KiB reads would double the bytes read.
SELECT count(), countIf(a != 0) FROM t_compact_selected_columns
SETTINGS max_read_buffer_size_local_fs = 8192, log_comment = '06155_buffer_limit';

SYSTEM FLUSH LOGS query_log;

-- With CODEC(NONE), allow room for marks, block framing and the first partial run.
SELECT log_comment, ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] BETWEEN read_bytes AND read_bytes * 1.5
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('06155_selected_columns', '06155_buffer_limit')
    AND type = 'QueryFinish' AND event_date >= yesterday()
ORDER BY log_comment;

DROP TABLE t_compact_selected_columns;
