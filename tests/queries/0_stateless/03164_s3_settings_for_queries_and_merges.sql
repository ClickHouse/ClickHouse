-- Tags: no-random-settings, no-fasttest, no-parallel

SET allow_prefetched_read_pool_for_remote_filesystem=0;
SET allow_prefetched_read_pool_for_local_filesystem=0;
SET max_threads = 1;
SET remote_read_min_bytes_for_seek = 100000;
-- Will affect INSERT, but not merge
SET s3_check_objects_after_upload=1;

DROP TABLE IF EXISTS t_compact_bytes_s3;
-- min_bytes_for_full_part_storage = 0: the test counts the S3 requests for the separate files of a part,
-- and on object storage a small part is in packed storage by default.
-- auto_statistics_types = '': otherwise the new materialize_statistics_on_insert default writes a
-- statistics.packed object per part, which adds S3 requests this test counts exactly.
-- compact_parts_max_granules_to_buffer = 1: the test counts requests for the granule-major layout read with a single buffer.
CREATE TABLE t_compact_bytes_s3(c1 UInt32, c2 UInt32, c3 UInt32, c4 UInt32, c5 UInt32)
ENGINE = MergeTree ORDER BY c1
SETTINGS index_granularity = 512, min_bytes_for_wide_part = '10G', storage_policy = 's3_no_cache', write_marks_for_substreams_in_compact_parts=1, auto_statistics_types = '', min_bytes_for_full_part_storage = 0, add_minmax_index_for_numeric_columns = 0, compact_parts_max_granules_to_buffer = 1;

INSERT INTO t_compact_bytes_s3 SELECT number, number, number, number, number FROM numbers(512 * 32 * 40);

SYSTEM CLEAR MARK CACHE;
OPTIMIZE TABLE t_compact_bytes_s3 FINAL;

SYSTEM CLEAR MARK CACHE;
SELECT count() FROM t_compact_bytes_s3 WHERE NOT ignore(c2, c4);
SYSTEM FLUSH LOGS query_log;

-- Errors in S3 requests will be automatically retried, however ProfileEvents can be wrong. That is why we subtract errors.
SELECT
    ProfileEvents['S3ReadRequestsCount'] - ProfileEvents['S3ReadRequestsErrors'],
    ProfileEvents['ReadBufferFromS3Bytes'] < ProfileEvents['ReadCompressedBytes'] * 1.1
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase()
    AND query ilike '%INSERT INTO t_compact_bytes_s3 SELECT number, number, number%';

SELECT
    ProfileEvents['S3ReadRequestsCount'] - ProfileEvents['S3ReadRequestsErrors'],
    ProfileEvents['ReadBufferFromS3Bytes'] < ProfileEvents['ReadCompressedBytes'] * 1.1
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish'
    AND current_database = currentDatabase()
    AND query ilike '%OPTIMIZE TABLE t_compact_bytes_s3 FINAL%';

DROP TABLE IF EXISTS t_compact_bytes_s3;
