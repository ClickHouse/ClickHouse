-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

SET allow_insert_into_iceberg = 1;
SET max_insert_threads = 1, max_threads = 1, max_block_size = 100, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS t_filter;
DROP TABLE IF EXISTS t_expand;

SELECT '--- a filter inserts fewer rows than it reads';
CREATE TABLE t_filter (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t_filter/', 'Parquet');
INSERT INTO t_filter SELECT number FROM numbers(10000) WHERE number % 10 = 0 SETTINGS iceberg_insert_snapshots_count = 4;
SELECT count(), sum(toUInt64(summary['added-records'])) FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't_filter';
SELECT count(), sum(x) FROM t_filter;

SELECT '--- arrayJoin inserts more rows than it reads';
CREATE TABLE t_expand (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/t_expand/', 'Parquet');
INSERT INTO t_expand SELECT arrayJoin([number, number]) FROM numbers(1000) SETTINGS iceberg_insert_snapshots_count = 4;
SELECT count(), sum(toUInt64(summary['added-records'])) FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't_expand';
SELECT count(), sum(x) FROM t_expand;

DROP TABLE t_filter;
DROP TABLE t_expand;
