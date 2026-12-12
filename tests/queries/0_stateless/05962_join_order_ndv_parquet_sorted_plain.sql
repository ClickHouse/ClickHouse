-- Tags: no-fasttest
-- Tag no-fasttest: needs S3

-- The compressed size of a `PLAIN`-encoded Parquet column does not tell its number of distinct values: a general
-- purpose codec also compresses the runs of equal values of sorted rows, and the order of the rows of a file is unknown.
-- Here 100000 rows of 5000 sorted values take about 10 KB, which would be estimated as 2 values and the self-join as
-- 5 billion rows instead of 2 million. With `use_parquet_metadata_statistics`, a column that is not fully
-- dictionary-encoded gets no number of distinct values.

SET use_statistics = 1;
SET use_parquet_metadata_statistics = 1;
SET estimate_distinct_values_from_metadata = 1;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0; -- Pinned because the test asserts on the estimates
SET query_plan_join_swap_table = 'auto';
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET s3_truncate_on_insert = 1;

INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '/05962/sorted_plain.parquet', format = Parquet, structure = 'k Int64')
SELECT toInt64(intDiv(number, 20)) FROM numbers(100000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_max_dictionary_size = 0,
    output_format_parquet_compression_method = 'zstd',
    -- Pinned because the test asserts on the compressed size of the single row group.
    max_block_size = 100000, output_format_parquet_row_group_size = 100000, output_format_parquet_row_group_size_bytes = 536870912,
    output_format_parquet_data_page_size = 1048576, output_format_parquet_use_data_page_v2 = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (k Int64) ENGINE = S3(s3_conn, filename = currentDatabase() || '/05962/sorted_plain.parquet', format = Parquet);

SELECT 'The column compresses to less than 2 bits per row';
SELECT sum(tupleElement(arrayJoin(arrayJoin(row_groups).columns), 'total_compressed_size')) * 8 < 2 * 100000
FROM s3(s3_conn, filename = currentDatabase() || '/05962/sorted_plain.parquet', format = ParquetMetadata);

SELECT count(), uniqExact(k) FROM t;
SELECT count() FROM t AS a JOIN t AS b ON a.k = b.k;

SELECT 'The rows of the file';
SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Left: rows estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b ON a.k = b.k);

SELECT 'The self-join is not estimated as a cross product of the runs of equal values';
SELECT toFloat64OrZero(extract(arrayStringConcat(groupArray(explain), '\n'), 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')) < 0.01
FROM (EXPLAIN SELECT count() FROM t AS a JOIN t AS b ON a.k = b.k);

DROP TABLE t;
