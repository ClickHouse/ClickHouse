-- Tags: no-fasttest
-- no-fasttest: needs Parquet and S3

-- A single Parquet file read in parallel without a filter is read roughly in the order of the file, so that rows that are
-- close in the file get into the same parts of an `INSERT SELECT`. With a filter, every stream reads from the whole file.

SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_insert_threads = 1, enable_parallel_replicas = 0;
-- Otherwise an `INSERT SELECT` without a filter reads with `max_insert_threads` threads, and the file is not split.
SET optimize_trivial_insert_select = 0;
SET parallelize_output_from_storages = 1, input_format_parquet_preserve_order = 0;
SET max_block_size = 1000, min_insert_block_size_rows = 4000, min_insert_block_size_bytes = 0;

-- 64 row groups, the last 4 are the largest. An object smaller than 8 MiB is not split.
INSERT INTO FUNCTION file(currentDatabase() || '_06571.parquet', Parquet)
SELECT number AS id, randomPrintableASCII(number < 60000 ? 150 : 2000) AS s FROM numbers(64000)
SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_row_group_size = 1000, output_format_parquet_compression_method = 'none';

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '_06571.parquet', format = Parquet)
SELECT number AS id, randomPrintableASCII(number < 60000 ? 150 : 2000) AS s FROM numbers(64000)
SETTINGS s3_truncate_on_insert = 1, output_format_parquet_row_group_size = 1000, output_format_parquet_compression_method = 'none';

SELECT num_row_groups FROM file(currentDatabase() || '_06571.parquet', ParquetMetadata);
SELECT num_row_groups, _size >= 8388608 FROM s3(s3_conn, filename = currentDatabase() || '_06571.parquet', format = ParquetMetadata);

CREATE TABLE t_file (id UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_s3 (id UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_file_filter (id UInt64) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t_file;
SYSTEM STOP MERGES t_s3;
SYSTEM STOP MERGES t_file_filter;

INSERT INTO t_file SELECT id FROM file(currentDatabase() || '_06571.parquet', Parquet) SETTINGS log_comment = '06571_file';
INSERT INTO t_s3 SELECT id FROM s3(s3_conn, filename = currentDatabase() || '_06571.parquet', format = Parquet) SETTINGS log_comment = '06571_s3';
INSERT INTO t_file_filter SELECT id FROM file(currentDatabase() || '_06571.parquet', Parquet) WHERE id < 1000000;

-- The rows of the last quarter of the file in the parts written first. With a filter, the largest row groups may come first, so they are not counted.
SELECT 'file', countIf(id >= 48000) FROM (SELECT id FROM t_file ORDER BY _block_number LIMIT 16000);
SELECT 's3', countIf(id >= 48000) FROM (SELECT id FROM t_s3 ORDER BY _block_number LIMIT 16000);
SELECT 'file, filter', countIf(id BETWEEN 48000 AND 59999) > 0 FROM (SELECT id FROM t_file_filter ORDER BY _block_number LIMIT 16000);

-- The reads without a filter were split.
SET max_block_size = DEFAULT;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['EngineFileLikeReadFiles'] > 1 FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06571_file', '06571_s3')
ORDER BY log_comment;

SELECT count(), sum(id) FROM t_file;
SELECT count(), sum(id) FROM t_s3;
SELECT count(), sum(id) FROM t_file_filter;

DROP TABLE t_file;
DROP TABLE t_s3;
DROP TABLE t_file_filter;
