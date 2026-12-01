-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

SET allow_insert_into_iceberg = 1;
SET max_block_size = 1000, min_insert_block_size_rows = 1000, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t4;
DROP TABLE IF EXISTS t8;

SELECT '--- four streams';
CREATE TABLE t4 (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t4/', 'Parquet');
INSERT INTO t4 SELECT number FROM numbers_mt(400000)
SETTINGS iceberg_insert_snapshots_count = 4, max_threads = 4, max_insert_threads = 4;
SELECT count(), sum(toUInt64(summary['added-records'])) FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't4';
SELECT count() FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 't4'
    AND parent_id NOT IN (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't4');
SELECT count(), sum(x) FROM t4;

SELECT '--- more streams than snapshots';
CREATE TABLE t8 (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t8/', 'Parquet');
INSERT INTO t8 SELECT number FROM numbers_mt(400000)
SETTINGS iceberg_insert_snapshots_count = 4, max_threads = 8, max_insert_threads = 8;
SELECT count(), sum(toUInt64(summary['added-records'])) FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't8';
SELECT count() FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 't8'
    AND parent_id NOT IN (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't8');
SELECT count(), sum(x) FROM t8;

DROP TABLE t4;
DROP TABLE t8;
