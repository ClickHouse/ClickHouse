DROP TABLE IF EXISTS t_parquet_single_chunk;

CREATE TABLE t_parquet_single_chunk (s FixedString(128)) ENGINE = Memory;

INSERT INTO t_parquet_single_chunk SELECT toFixedString(toString(number), 128) FROM numbers(1000000)
SETTINGS max_block_size = 1000000, max_threads = 1, max_insert_threads = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SET max_threads = 1, max_insert_threads = 1, max_block_size = 1000000;
SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_parallel_encoding = 0;
SET output_format_parquet_compression_method = 'none';
SET output_format_parquet_max_dictionary_size = 0;
SET output_format_parquet_write_bloom_filter = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_06413_whole.parquet', Parquet) SELECT s FROM t_parquet_single_chunk
SETTINGS output_format_parquet_row_group_size = 1000000, max_memory_usage = 100000000;

INSERT INTO FUNCTION file(currentDatabase() || '_06413_split.parquet', Parquet) SELECT s FROM t_parquet_single_chunk
SETTINGS output_format_parquet_row_group_size = 100000, max_memory_usage = 100000000;

SELECT num_rows, num_row_groups FROM file(currentDatabase() || '_06413_whole.parquet', ParquetMetadata);
SELECT num_rows, num_row_groups FROM file(currentDatabase() || '_06413_split.parquet', ParquetMetadata);

SELECT count(), sum(toUInt64(toStringCutToZero(s))) FROM file(currentDatabase() || '_06413_whole.parquet', Parquet);
SELECT count(), sum(toUInt64(toStringCutToZero(s))) FROM file(currentDatabase() || '_06413_split.parquet', Parquet);

DROP TABLE t_parquet_single_chunk;
