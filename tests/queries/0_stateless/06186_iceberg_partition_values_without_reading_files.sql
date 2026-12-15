-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: Iceberg needs Avro for its metadata
-- Tag no-replicated-database: the replicated DDL worker evaluates the `IcebergLocal` arguments without the session, so it does not see the `TEMPORARY TABLE iceberg_path`

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, iceberg_delete_data_on_drop = 0, async_insert = 0;
SET use_query_condition_cache = 0, use_parquet_metadata_cache = 0, use_cache_for_count_from_files = 0;

CREATE TEMPORARY TABLE iceberg_path AS
WITH if(changed, trimBoth(value), 'user_files/') AS user_files_path
SELECT concat(
    if(startsWith(user_files_path, '/'), '', (SELECT path FROM system.disks WHERE name = 'default')),
    user_files_path, '/', currentDatabase(), '/06186_iceberg_partition_values_without_reading_files/') AS path
FROM system.server_settings WHERE name = 'user_files_path';

CREATE TABLE t (p Int32, s String, x Int64) ENGINE = IcebergLocal((SELECT path FROM iceberg_path), 'Parquet') PARTITION BY (p, s);
INSERT INTO t SELECT number % 5, toString(number % 3), number FROM numbers(1000);
INSERT INTO t SELECT number % 5, toString(number % 3), number FROM numbers(1000, 500);

SELECT 'only partition columns';
SELECT p, count() FROM t GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_group_by';
SELECT DISTINCT s FROM t ORDER BY s SETTINGS log_comment = 'q06186_distinct';
SELECT count() FROM t WHERE p = 3 SETTINGS log_comment = 'q06186_where';
SELECT count() FROM t PREWHERE p IN (1, 2) WHERE s != '0' SETTINGS log_comment = 'q06186_prewhere';
SELECT p, s, count(), min(_file LIKE '%.parquet') FROM t WHERE p >= 3 GROUP BY p, s ORDER BY p, s SETTINGS log_comment = 'q06186_virtual';

SELECT 'the files are read with the setting disabled';
SELECT p, count() FROM t GROUP BY p ORDER BY p SETTINGS use_iceberg_partition_values_without_reading_files = 0, log_comment = 'q06186_disabled';

SELECT 'other columns';
SELECT count() FROM t WHERE p = 3 AND x > 100 SETTINGS log_comment = 'q06186_other_column';
SELECT max(_row_number) FROM t WHERE p = 3 SETTINGS log_comment = 'q06186_row_number';

SELECT 'a file with deletes';
DELETE FROM t WHERE x < 10 AND p = 4;
SELECT p, count() FROM t GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_deletes';

SELECT 'min and max from the bounds';
SET optimize_min_max_from_files = 1, optimize_trivial_min_max_query = 1;
SELECT p, min(x), max(x) FROM t GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_minmax_group_by_with_deletes';
SELECT min(x), max(x) FROM t WHERE p IN (1, 3) SETTINGS log_comment = 'q06186_minmax_where';
SELECT p % 2 AS k, max(x) FROM t WHERE p < 4 GROUP BY k ORDER BY k SETTINGS log_comment = 'q06186_minmax_key_expression';
SELECT s, max(x) FROM t PREWHERE p = 2 GROUP BY s ORDER BY s SETTINGS log_comment = 'q06186_minmax_prewhere';
SELECT max(x) FROM t WHERE p = 1 AND x < 1000 SETTINGS log_comment = 'q06186_minmax_filter_on_other_column';
SELECT max(x) FROM t WHERE p = 1 SETTINGS optimize_min_max_from_files = 0, log_comment = 'q06186_minmax_disabled';
SELECT max(x) FROM t WHERE p = 1 SETTINGS optimize_trivial_min_max_query = 0, log_comment = 'q06186_minmax_bounds_not_trusted';

CREATE TABLE t2 (p Int32, n Nullable(Int64), d Date32, s String) ENGINE = IcebergLocal((SELECT concat(path, 'nullable/') FROM iceberg_path), 'Parquet') PARTITION BY p;
INSERT INTO t2 VALUES (0, NULL, '2020-01-01', 'a'), (0, NULL, '2020-01-05', 'b'), (1, 10, '2021-03-01', 'c'), (1, NULL, '2019-12-31', 'd'), (1, -5, '2022-01-01', 'e');
SELECT p, min(n), max(n), min(d), max(d) FROM t2 GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_minmax_nullable';
SELECT p, max(s) FROM t2 GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_minmax_string';
ALTER TABLE t2 ADD COLUMN y Nullable(Int64);
INSERT INTO t2 VALUES (1, 100, '2023-01-01', 'f', 7);
SELECT p, max(n), max(d) FROM t2 GROUP BY p ORDER BY p SETTINGS log_comment = 'q06186_minmax_schema_evolution';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['ObjectStorageReadObjects'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'q06186\_%'
ORDER BY event_time_microseconds;

DROP TABLE t;
DROP TABLE t2;
