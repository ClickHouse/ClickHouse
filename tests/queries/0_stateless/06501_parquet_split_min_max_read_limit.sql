-- Tags: no-fasttest, no-parallel-replicas
-- no-fasttest: uses MinIO via s3_conn.
-- no-parallel-replicas: the total is shared by local sources.
SET s3_truncate_on_insert = 1, async_insert = 0;

-- Exceed the 8 MiB split threshold and provide multiple row groups.
INSERT INTO FUNCTION s3(s3_conn, filename = '06501/' || currentDatabase() || '_split.parquet', format = Parquet)
SELECT cityHash64(number) AS x FROM numbers(1200000)
SETTINGS output_format_parquet_row_group_size = 50000, output_format_parquet_compression_method = 'none',
    max_block_size = 50000, max_insert_threads = 1;

-- The right side reads only statistics. The numbers source checks the query-wide total against the limit.
SELECT count() FROM numbers(1) AS n CROSS JOIN
(
    SELECT min(x), max(x) FROM s3(s3_conn, filename = '06501/' || currentDatabase() || '_split.parquet')
) AS f
SETTINGS max_threads = 2, max_threads_min_free_memory_per_thread = 0, input_format_parquet_preserve_order = 0,
    parallelize_output_from_storages = 1, optimize_min_max_from_files = 1, use_query_condition_cache = 0,
    max_rows_to_read = 5000, read_overflow_mode = 'throw', join_algorithm = 'hash', query_plan_join_swap_table = 'false',
    log_comment = '06501_split_min_max_limit';

-- Verify that the object was split and multiple buckets used statistics.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['ParquetReadMinMaxFromStatistics'] > 1
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06501_split_min_max_limit'
ORDER BY event_time_microseconds DESC LIMIT 1;
