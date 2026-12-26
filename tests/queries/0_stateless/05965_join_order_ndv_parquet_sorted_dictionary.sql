-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- With `use_parquet_metadata_statistics`, the number of distinct values of a dictionary-encoded Parquet column is
-- estimated from the dictionary pages of some row groups. A row group is a contiguous part of a file, not a random
-- sample of it: for sorted rows, each row group has a few of the values, and the dictionaries of the row groups do not
-- overlap. Here each row group of 100 rows has a single value of 1000; taken as random samples, the dictionaries would
-- say a single value and the self-join would be estimated as a cross product of 10 billion rows instead of 10 million.
-- The bounds of the row groups tell which row groups can share the values of a dictionary.

SET use_statistics = 1;
SET use_parquet_metadata_statistics = 1;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0; -- Pinned because the test asserts on the estimates
SET query_plan_join_swap_table = 'auto';
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET s3_truncate_on_insert = 1;

-- Pinned because the test needs the row groups of 100 rows, all dictionary-encoded.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/05965/sorted.parquet', format = Parquet, structure = 'k Int64')
SELECT toInt64(intDiv(number, 100)) FROM numbers(100000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_row_group_size = 100,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_max_dictionary_size = 1048576, max_block_size = 100000;

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/05965/random.parquet', format = Parquet, structure = 'k Int64')
SELECT toInt64(cityHash64(number) % 1000) FROM numbers(100000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_row_group_size = 1000,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_max_dictionary_size = 1048576, max_block_size = 100000;

-- Two files, each sorted, of the same values.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/05965/files/1.parquet', format = Parquet, structure = 'k Int64')
SELECT toInt64(intDiv(number, 100)) FROM numbers(100000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_row_group_size = 100,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_max_dictionary_size = 1048576, max_block_size = 100000;

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/05965/files/2.parquet', format = Parquet, structure = 'k Int64')
SELECT toInt64(intDiv(number, 100)) FROM numbers(100000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_row_group_size = 100,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_max_dictionary_size = 1048576, max_block_size = 100000;

DROP TABLE IF EXISTS sorted;
DROP TABLE IF EXISTS random;
DROP TABLE IF EXISTS files;
CREATE TABLE sorted (k Int64) ENGINE = S3(s3_conn, filename = currentDatabase() || '/05965/sorted.parquet', format = Parquet);
CREATE TABLE random (k Int64) ENGINE = S3(s3_conn, filename = currentDatabase() || '/05965/random.parquet', format = Parquet);
CREATE TABLE files (k Int64) ENGINE = S3(s3_conn, filename = currentDatabase() || '/05965/files/*.parquet', format = Parquet);

SELECT 'The row groups';
SELECT count(), min(tupleElement(row_group, 'num_rows')), max(tupleElement(row_group, 'num_rows'))
FROM s3(s3_conn, filename = currentDatabase() || '/05965/sorted.parquet', format = ParquetMetadata) ARRAY JOIN row_groups AS row_group;

SELECT 'The rows and distinct values';
SELECT count(), uniqExact(k) FROM sorted;
SELECT count(), uniqExact(k) FROM random;
SELECT count(), uniqExact(k) FROM files;

SELECT 'The estimated numbers of distinct values are about 1000: sorted, in random order, two sorted files';
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)'))) BETWEEN 900 AND 1100
FROM (EXPLAIN SELECT count() FROM sorted AS a JOIN sorted AS b ON a.k = b.k);
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)'))) BETWEEN 900 AND 1100
FROM (EXPLAIN SELECT count() FROM random AS a JOIN random AS b ON a.k = b.k);
SELECT round(1 / toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)'))) BETWEEN 900 AND 1100
FROM (EXPLAIN SELECT count() FROM files AS a JOIN files AS b ON a.k = b.k);

DROP TABLE sorted;
DROP TABLE random;
DROP TABLE files;
