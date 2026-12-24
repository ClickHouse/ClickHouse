-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

SET allow_insert_into_iceberg = 1;
SET max_insert_threads = 1, max_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t/', 'Parquet');

SELECT '--- default: one snapshot';
INSERT INTO t SELECT number FROM numbers(1000);
SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't';

SELECT '--- an interval longer than the insert: one snapshot';
INSERT INTO t SELECT number + 1000 FROM numbers(1000) SETTINGS iceberg_insert_snapshot_interval_minutes = 60;
SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't';

SELECT '--- an interval shorter than a commit: a snapshot per block, each a parent of the next';
INSERT INTO t SELECT number + 2000 FROM numbers(500) SETTINGS iceberg_insert_snapshot_interval_minutes = 0.0000002;
SELECT summary['added-records'], summary['total-records']
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't'
ORDER BY toUInt64(summary['total-records']);
SELECT count() FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 't' AND parent_id != 0
    AND parent_id NOT IN (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't');
SELECT count(), sum(x) FROM t;

INSERT INTO t SELECT 1 SETTINGS iceberg_insert_snapshot_interval_minutes = -1; -- { serverError BAD_ARGUMENTS }

DROP TABLE t;

SELECT '--- sorted and partitioned';
DROP TABLE IF EXISTS t_sorted;
CREATE TABLE t_sorted (x Int64, p Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t_sorted/', 'Parquet')
PARTITION BY p ORDER BY x;
INSERT INTO t_sorted SELECT 1000 - number, number % 2 FROM numbers(300) SETTINGS iceberg_insert_snapshot_interval_minutes = 0.0000002;
SELECT summary['added-records'], summary['added-data-files']
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't_sorted'
ORDER BY toUInt64(summary['total-records']);
SELECT p, count(), min(x), max(x) FROM t_sorted GROUP BY p ORDER BY p;
DROP TABLE t_sorted;
