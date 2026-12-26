-- Tags: no-fasttest
-- no-fasttest: Parquet and MinIO
-- Random settings limits: output_format_parquet_data_page_size=(1024, None); output_format_parquet_row_group_size=(10000, None); output_format_parquet_max_dictionary_size=(1024, None)
-- The limits keep the 10M-row write below from making a page or a row group per few rows, or a plain-encoded column.

SET optimize_count_from_files = 1, optimize_trivial_count_query = 1, use_cache_for_count_from_files = 0, parallel_replicas_for_cluster_engines = 0;

-- 10M rows of UInt64: the count chunk of the file holds all of them, 76 MiB if its placeholder were materialized.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '_count_big.parquet', format = Parquet, structure = 'x UInt64')
    SELECT 0 FROM numbers(10000000) SETTINGS s3_truncate_on_insert = 1;
SELECT count() FROM s3(s3_conn, filename = currentDatabase() || '_count_big.parquet', format = Parquet, structure = 'x UInt64')
    SETTINGS max_memory_usage = '40Mi';
