-- Tags: no-fasttest, no-distributed-cache, no-random-detach
-- no-fasttest: needs MinIO.
-- no-distributed-cache: reads through the distributed cache take another read path.
-- Tag no-random-detach: the second `SELECT` expects no `EncryptionHeaderCacheMisses`, and a reattached part reads
--   files the first `SELECT` never opened, such as the primary index, which a just written part has in memory

-- Dropping a table without a UUID clears the caches keyed by data paths, which the encryption headers are not.

DROP TABLE IF EXISTS t_encrypted;

CREATE TABLE t_encrypted (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache_encrypted', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0, index_granularity = 1024;

INSERT INTO t_encrypted SELECT number, toString(number) FROM numbers(200000) SETTINGS max_insert_threads = 1;
OPTIMIZE TABLE t_encrypted FINAL;

SELECT sum(length(s)) FROM t_encrypted WHERE k BETWEEN 10000 AND 60000
SETTINGS max_threads = 1, remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_uncompressed_cache = 0,
    use_page_cache_for_object_storage = 0, use_page_cache_for_disks_without_file_cache = 0, use_columns_cache = 0,
    enable_parallel_replicas = 0, allow_prefetched_read_pool_for_remote_filesystem = 0, use_query_cache = 0;

SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'fatal'; -- the server warns that the Ordinary engine is deprecated
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt8) ENGINE = MergeTree ORDER BY x;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SELECT sum(length(s)) FROM t_encrypted WHERE k BETWEEN 10000 AND 60000
SETTINGS max_threads = 1, remote_filesystem_read_method = 'threadpool', remote_filesystem_read_prefetch = 1, use_uncompressed_cache = 0,
    use_page_cache_for_object_storage = 0, use_page_cache_for_disks_without_file_cache = 0, use_columns_cache = 0,
    enable_parallel_replicas = 0, allow_prefetched_read_pool_for_remote_filesystem = 0, use_query_cache = 0, log_comment = '06037_again';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['EncryptionHeaderCacheHits'] > 0, ProfileEvents['EncryptionHeaderCacheMisses'] = 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06037_again';

DROP TABLE t_encrypted;
