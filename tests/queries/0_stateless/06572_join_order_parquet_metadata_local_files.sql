-- Tags: no-fasttest
-- `Parquet` is not built in fasttest.

SET use_statistics = 1, use_parquet_metadata_statistics = 1, use_cache_for_count_from_files = 0;
SET query_plan_optimize_join_order_algorithm = 'dpsub', query_plan_optimize_join_order_limit = 10,
    query_plan_optimize_join_order_randomize = 0, use_hash_table_stats_for_join_reordering = 0,
    query_plan_join_swap_table = 'auto', enable_join_runtime_filters = 0, enable_parallel_replicas = 0;
SET join_default_strictness = 'ALL', input_format_allow_seeks = 1, engine_file_truncate_on_insert = 1, engine_file_skip_empty_files = 1, max_threads = 1;

-- Each file has the same 100 keys. The row counts add up, the distinct counts overlap.
INSERT INTO FUNCTION file(currentDatabase() || '_06572_a.parquet', Parquet, 'id UInt64, k String')
SELECT number, 'key ' || toString(number % 100) FROM numbers(10000)
SETTINGS output_format_parquet_use_custom_encoder = 1, output_format_parquet_max_dictionary_size = 1048576,
    output_format_parquet_row_group_size = 10000, max_block_size = 10000,
    output_format_parquet_row_group_size_bytes = 536870912, output_format_parquet_data_page_size = 1048576;
INSERT INTO FUNCTION file(currentDatabase() || '_06572_b.parquet', RawBLOB)
SELECT * FROM file(currentDatabase() || '_06572_a.parquet', RawBLOB, 'data String');
INSERT INTO FUNCTION file(currentDatabase() || '_06572_empty.parquet', RawBLOB) SELECT '';

-- An explicit schema and a glob require statistics independent of schema inference.
DROP VIEW IF EXISTS local_files;
CREATE VIEW local_files AS SELECT k FROM file(currentDatabase() || '_06572_{a,b,empty}.parquet', Parquet, 'k String');
SELECT extract(plan, 'Left: rows estimated ([^\n]+)'),
    round(1 / toFloat64OrZero(extract(plan, 'Selectivity: estimated \\(NDV\\) ([0-9.e+-]+)')))
FROM
(
    SELECT arrayStringConcat(groupArray(explain), '\n') AS plan
    FROM (EXPLAIN SELECT count() FROM local_files AS a JOIN local_files AS b ON a.k = b.k)
);
SELECT count() FROM local_files AS a JOIN local_files AS b ON a.k = b.k;

SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Left: rows estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM local_files AS a JOIN local_files AS b ON a.k = b.k)
SETTINGS use_parquet_metadata_statistics = 0;

SELECT extract(arrayStringConcat(groupArray(explain), '\n'), 'Left: rows estimated ([^\n]+)')
FROM (EXPLAIN SELECT count() FROM local_files AS a JOIN local_files AS b ON a.k = b.k SETTINGS input_format_allow_seeks = 0);
DROP VIEW local_files;

-- The range leaves five rows in each file. Only that side of the join fits in the hash table.
INSERT INTO FUNCTION file(currentDatabase() || '_06572_small.parquet', Parquet, 'k String')
SELECT 'key ' || toString(number) FROM numbers(20);
SELECT count() FROM file(currentDatabase() || '_06572_small.parquet', Parquet, 'k String') AS a
JOIN file(currentDatabase() || '_06572_{a,b}.parquet', Parquet, 'id UInt64, k String') AS b ON a.k = b.k
WHERE b.id < 5
SETTINGS join_algorithm = 'hash', max_rows_in_join = 15, join_overflow_mode = 'throw';

-- Only the file selected by `_file` has a footer. Planning must skip the other one just as the reader does.
INSERT INTO FUNCTION file(currentDatabase() || '_06572_skip.parquet', RawBLOB) SELECT 'invalid';
SELECT count() FROM
(
    SELECT k FROM file(currentDatabase() || '_06572_{a,skip}.parquet', Parquet, 'k String')
    WHERE _file = currentDatabase() || '_06572_a.parquet'
) AS a JOIN file(currentDatabase() || '_06572_b.parquet', Parquet, 'k String') AS b ON a.k = b.k;
