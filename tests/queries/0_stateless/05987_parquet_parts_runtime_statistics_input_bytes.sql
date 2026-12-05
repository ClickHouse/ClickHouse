-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A read of a data part in Parquet format counts the column chunks that it loads from the file into the input bytes
-- of the runtime dataflow statistics, which automatic parallel replicas price a read with. They used to be zero
-- for such parts, as if a scan of them cost nothing.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_input_bytes;

CREATE TABLE t_parquet_input_bytes (id UInt64, s String, other String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 10000, parquet_row_group_granularity_bytes = 0;

INSERT INTO t_parquet_input_bytes SELECT number, randomPrintableASCII(128), randomPrintableASCII(64) FROM numbers(100000);

SELECT part_type, rows, marks FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_input_bytes' AND active;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 2, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET automatic_parallel_replicas_min_bytes_per_replica = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- With unused columns kept, the plan with parallel replicas of a read filtered by the primary key does not match the
-- single-replica plan, and no statistics are collected at all, see `05292_autopr_stats_key_constants`.
SET query_plan_remove_unused_columns = 1;
-- A row group served from the columns cache is not loaded from the file.
SET use_columns_cache = 0;

SELECT id % 10, sum(length(s)) FROM t_parquet_input_bytes GROUP BY 1 FORMAT Null SETTINGS log_comment = '05987_two_columns';
SELECT id % 10, count() FROM t_parquet_input_bytes GROUP BY 1 FORMAT Null SETTINGS log_comment = '05987_one_column';
-- Three row groups of ten.
SELECT id % 10, sum(length(s)) FROM t_parquet_input_bytes WHERE id < 25000 GROUP BY 1 FORMAT Null SETTINGS log_comment = '05987_three_row_groups';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

-- The bytes on disk of the columns that each query reads. The values are random, so the row groups of a column
-- have nearly the same size.
WITH
    (SELECT sumIf(column_data_compressed_bytes, column = 'id') FROM system.parts_columns
        WHERE database = currentDatabase() AND table = 't_parquet_input_bytes' AND active) AS id_bytes,
    (SELECT sumIf(column_data_compressed_bytes, column = 's') FROM system.parts_columns
        WHERE database = currentDatabase() AND table = 't_parquet_input_bytes' AND active) AS s_bytes,
    multiIf(
        log_comment = '05987_two_columns', id_bytes + s_bytes,
        log_comment = '05987_one_column', id_bytes,
        (id_bytes + s_bytes) * 0.3) AS expected_bytes
SELECT
    log_comment,
    ProfileEvents['RuntimeDataflowStatisticsInputBytes'] BETWEEN expected_bytes / 1.1 AND expected_bytes * 1.1 AS input_bytes_match_disk
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('05987_two_columns', '05987_one_column', '05987_three_row_groups')
    AND type = 'QueryFinish'
ORDER BY log_comment;

DROP TABLE t_parquet_input_bytes;
