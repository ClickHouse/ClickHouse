-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

-- A row count stored by a run in memory is capped by the rows of the current data lake files, so after the table shrinks
-- the first split of a grace hash join does not go to more buckets than doubling reaches.
SET allow_insert_into_iceberg = 1, async_insert = 0, use_iceberg_metadata_files_cache = 0, iceberg_delete_data_on_drop = 1;
SET use_datalake_metadata_statistics = 1, use_statistics = 1;
SET grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 1024, max_threads = 1, max_block_size = 65536,
    max_bytes_ratio_before_external_join = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 64,
    query_plan_optimize_join_order_randomize = 0, enable_parallel_replicas = 0, collect_hash_table_stats_during_joins = 1,
    max_entries_for_hash_table_stats = 10000, temporary_files_buffer_size = 16384;

-- Resolve relative user-files paths against the server's data directory.
CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06057_grace_hash_join_buckets_data_lake/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t_ice (k Int64, v String) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet');
INSERT INTO t_ice SELECT number % 100000, toString(number) FROM numbers(2000000);
SELECT count() FROM numbers(100000) AS l JOIN t_ice AS r ON toInt64(l.number) = r.k
    SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 0;

TRUNCATE TABLE t_ice;
INSERT INTO t_ice SELECT number % 100000, toString(number) FROM numbers(200000);

SELECT with_count.1 <= by_doubling.1 AND with_count.2 < by_doubling.2 FROM (SELECT
    (SELECT (toUInt32(extract(explain, 'buckets ([0-9]+)')), toUInt32(extract(explain, 'rehashes ([0-9]+)'))) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(100000) AS l JOIN t_ice AS r ON toInt64(l.number) = r.k
        SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 12000000)
        WHERE explain LIKE '%rehashes%') AS with_count,
    (SELECT (toUInt32(extract(explain, 'buckets ([0-9]+)')), toUInt32(extract(explain, 'rehashes ([0-9]+)'))) FROM (EXPLAIN ANALYZE
        SELECT count() FROM numbers(100000) AS l JOIN t_ice AS r ON toInt64(l.number) = r.k
        SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 12000000, collect_hash_table_stats_during_joins = 0)
        WHERE explain LIKE '%rehashes%') AS by_doubling);

DROP TABLE t_ice;
