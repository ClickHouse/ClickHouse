-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

SET allow_insert_into_iceberg = 1;
SET max_block_size = 1000, min_insert_block_size_rows = 1000, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t;

SELECT '--- every stream commits a snapshot per block';
CREATE TABLE t (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t/', 'Parquet');
INSERT INTO t SELECT number FROM numbers_mt(20000)
SETTINGS iceberg_insert_snapshot_interval_minutes = 0.0000002, max_threads = 4, max_insert_threads = 4;
SELECT count(), sum(toUInt64(summary['added-records'])), uniqExact(summary['added-records'])
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't';
SELECT count() FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 't'
    AND parent_id NOT IN (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't');
SELECT count(), sum(x) FROM t;

DROP TABLE t;
