-- Tags: no-fasttest, atomic-database, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS mv_incremental;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS dst_incremental;

CREATE TABLE src (x Int64) ENGINE = MergeTree ORDER BY x
SETTINGS
    index_granularity = 100,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';
INSERT INTO src SELECT number FROM numbers(1000);

SELECT '--- a refresh in four snapshots';
CREATE TABLE dst (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/dst/', 'Parquet');
CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND TO dst EMPTY
AS SELECT x FROM src
SETTINGS allow_insert_into_iceberg = 1, iceberg_insert_snapshots_count = 4,
    max_threads = 1, max_insert_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT summary['added-records'], summary['total-records']
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'dst'
ORDER BY toUInt64(summary['total-records']);
SELECT count() FROM system.iceberg_history
WHERE database = currentDatabase() AND table = 'dst' AND parent_id != 0
    AND parent_id NOT IN (SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'dst');
SELECT count(), sum(x) FROM dst;

SELECT '--- an incremental refresh in one snapshot, with its cursor';
CREATE TABLE dst_incremental (x Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/dst_incremental/', 'Parquet');
CREATE MATERIALIZED VIEW mv_incremental REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO dst_incremental EMPTY
AS SELECT x FROM src
SETTINGS allow_insert_into_iceberg = 1, iceberg_insert_snapshots_count = 4,
    max_threads = 1, max_insert_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;
SYSTEM REFRESH VIEW mv_incremental;
SYSTEM WAIT VIEW mv_incremental;
INSERT INTO src SELECT number + 1000 FROM numbers(1000);
SYSTEM REFRESH VIEW mv_incremental;
SYSTEM WAIT VIEW mv_incremental;
SELECT summary['added-records'], summary['total-records'], summary['clickhouse.refresh-cursor'] != ''
FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'dst_incremental'
ORDER BY toUInt64(summary['total-records']);
SELECT count(), sum(x) FROM dst_incremental;

DROP TABLE mv;
DROP TABLE mv_incremental;
DROP TABLE src;
DROP TABLE dst;
DROP TABLE dst_incremental;
