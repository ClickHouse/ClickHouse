-- Tags: no-fasttest
-- Requires MinIO.

-- Start far enough into the part that a prefetch at offset zero cannot cover the requested mark.
-- The first read should reuse the prefetch after a cache miss.

DROP TABLE IF EXISTS t_cached_compressed_prefetch;

CREATE TABLE t_cached_compressed_prefetch (id UInt64, x UInt64, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS storage_policy = 's3_no_cache', index_granularity = 1024, index_granularity_bytes = '100Mi',
    min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_cached_compressed_prefetch SELECT number, number * 3, toString(number) FROM numbers(300000)
SETTINGS max_insert_threads = 1, max_insert_block_size = 300000, min_insert_block_size_rows = 300000;

SELECT sum(x), sum(length(s)) FROM t_cached_compressed_prefetch
WHERE id >= 262144
SETTINGS use_uncompressed_cache = 1, allow_prefetched_read_pool_for_remote_filesystem = 1,
    remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_reader_executor = 0,
    max_read_buffer_size_remote_fs = 65536, use_page_cache_for_disks_without_file_cache = 0,
    force_read_through_distributed_cache = 0, use_columns_cache = 0, max_threads = 1,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'cached_compressed_prefetch';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['UncompressedCacheMisses'] > 0, ProfileEvents['RemoteFSPrefetches'] > 0, ProfileEvents['RemoteFSCancelledPrefetches']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'cached_compressed_prefetch';

DROP TABLE t_cached_compressed_prefetch;
