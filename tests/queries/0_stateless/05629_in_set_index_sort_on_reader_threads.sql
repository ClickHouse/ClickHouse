-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).
-- Tag need-query-parameters: the path of the table contains the database name.
-- Random settings limits: max_bytes_before_external_set=(0, 0); max_bytes_ratio_before_external_set=(0, 0)

-- The readers of an Iceberg table prune its manifests concurrently, each with its own condition, so such a condition
-- sorts a set of `IN` with at least 262144 elements on one thread, not on the `SortBlock` pool.

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;

CREATE TABLE t (k Int64, v Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t/', 'Parquet');
-- One manifest per insert. The set matches every row of the first four files and none of the last, which the pruning skips.
INSERT INTO t SELECT number, number % 2 FROM numbers(1000);
INSERT INTO t SELECT number + 1000, number % 2 FROM numbers(1000);
INSERT INTO t SELECT number + 2000, number % 2 FROM numbers(1000);
INSERT INTO t SELECT number + 3000, number % 2 FROM numbers(1000);
INSERT INTO t SELECT number + 1000000, number % 2 FROM numbers(1000);

SET log_queries = 1, log_query_threads = 1, log_queries_min_query_duration_ms = 0;
-- Neither free memory nor CPU slots may lower the threads of the pool, so its use does not depend on the load of the server.
SET max_threads_min_free_memory_per_thread = 0, use_concurrency_control_for_indexes = 0;
SELECT count() FROM t WHERE (k, v) IN (SELECT toInt64(number * 7919 % 300000), toInt64(number % 2) FROM numbers(300000))
SETTINGS max_threads = 4, max_threads_for_indexes = 4, use_iceberg_partition_pruning = 1, use_query_condition_cache = 0, log_comment = '05629_iceberg_readers';
SYSTEM FLUSH LOGS query_log, query_thread_log;
SELECT
    ProfileEvents['IcebergMinMaxIndexPrunedFiles'] > 0 AS pruned,
    query_id IN (
        SELECT initial_query_id
        FROM system.query_thread_log
        WHERE event_date >= yesterday() AND thread_name = 'SortBlock'
    ) AS sorted_on_pool
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '05629_iceberg_readers';

DROP TABLE t;
