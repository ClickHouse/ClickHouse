-- Tags: no-fasttest, no-parallel, no-parallel-replicas
-- Tag no-fasttest: needs S3
-- Tag no-parallel: the columns cache is system-wide; the test drops it and asserts what the reads hit
-- Tag no-parallel-replicas: profile events are not available on the second replica

-- A Parquet file in S3 whose footer and columns are all in the caches is read without opening it
-- (`ParquetFullyCachedInputFormat`). Its row group is served in blocks smaller than a chunk of the columns cache, so
-- the rows of each block are copied out of the cached chunks. With more than one parsing thread for the reader, the
-- columns of a block are copied by several threads; with `max_parsing_threads = 1`, by the thread of the source.

SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1, use_parquet_metadata_cache = 1;
SET input_format_parquet_prefer_block_bytes = 4000000, max_threads = 4;
-- The number of blocks and of copy tasks depends on the block size settings.
SET max_block_size = 65536, input_format_parquet_max_block_size = 65536, input_format_parquet_preserve_order = 0,
    input_format_parquet_page_filter_push_down = 1, input_format_parquet_use_offset_index = 1;
SYSTEM DROP COLUMNS CACHE;

-- Wide rows (about 1.4 KB) in one row group of 30000 rows: a single chunk of the cache, read in blocks of a few MB.
INSERT INTO FUNCTION s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SELECT
    number AS id,
    concat(toString(number * 1), repeat('a', 100)) AS s1,
    concat(toString(number * 2), repeat('b', 100)) AS s2,
    concat(toString(number * 3), repeat('c', 100)) AS s3,
    concat(toString(number * 4), repeat('d', 100)) AS s4,
    concat(toString(number * 5), repeat('e', 100)) AS s5,
    concat(toString(number * 6), repeat('f', 100)) AS s6,
    concat(toString(number * 7), repeat('g', 100)) AS s7,
    concat(toString(number * 8), repeat('h', 100)) AS s8,
    concat(toString(number * 9), repeat('i', 100)) AS s9,
    concat(toString(number * 10), repeat('j', 100)) AS s10,
    concat(toString(number * 11), repeat('k', 100)) AS s11,
    concat(toString(number * 12), repeat('l', 100)) AS s12,
    toDateTime(1700000000 + number) AS d
FROM numbers(30000)
SETTINGS s3_truncate_on_insert = 1, output_format_parquet_row_group_size = 1000000, output_format_parquet_row_group_size_bytes = 1073741824;

-- Fills the caches.
SELECT 'fill', count(), sum(cityHash64(*)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS log_comment = '06312_fill';
SELECT 'uncached', count(), sum(cityHash64(*)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS use_columns_cache = 0;
SELECT 'parallel', count(), sum(cityHash64(*)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS max_parsing_threads = 4, log_comment = '06312_parallel';
SELECT 'one thread', count(), sum(cityHash64(*)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS max_parsing_threads = 1, log_comment = '06312_one_thread';
-- A part of the columns, in the order of the file.
SELECT 'some columns', count(), sum(cityHash64(id, s1, s12, d)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS max_parsing_threads = 4, input_format_parquet_prefer_block_bytes = 100000, log_comment = '06312_some_columns';
SELECT 'some columns uncached', count(), sum(cityHash64(id, s1, s12, d)) FROM s3(s3_conn, filename = concat(currentDatabase(), '_06312/wide.parquet'), format = Parquet)
SETTINGS use_columns_cache = 0, input_format_parquet_prefer_block_bytes = 100000;

SYSTEM FLUSH LOGS query_log;

-- From the caches only, in many blocks; the copies of the columns are tasks only with more than one parsing thread.
SELECT log_comment,
    ProfileEvents['ObjectStorageReadObjects'], ProfileEvents['ColumnsCacheMisses'], ProfileEvents['ColumnsCacheHits'] > 0,
    ProfileEvents['ParquetDecodingTasks'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06312_parallel', '06312_one_thread', '06312_some_columns')
ORDER BY event_time_microseconds;
