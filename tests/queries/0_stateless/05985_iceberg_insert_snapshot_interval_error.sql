-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

SET allow_insert_into_iceberg = 1;
SET max_threads = 1, max_insert_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t/', 'Parquet');

INSERT INTO t SELECT number + throwIf(number = 750) FROM numbers(1000)
SETTINGS iceberg_insert_snapshot_interval_minutes = 0.0000002; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT summary['added-records'], summary['total-records']
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't'
ORDER BY toUInt64(summary['total-records']);
SELECT count(), min(x), max(x) FROM t;
SELECT count() FROM file({CLICKHOUSE_DATABASE:String} || '/t/data/*.parquet', 'One');
SELECT countIf(_file NOT LIKE 'snap-%'), countIf(_file LIKE 'snap-%')
FROM file({CLICKHOUSE_DATABASE:String} || '/t/metadata/*.avro', 'One');

INSERT INTO t SELECT number + 1000 FROM numbers(100);
SELECT count(), max(x) FROM t;

DROP TABLE t;
