-- Tags: no-fasttest, need-query-parameters
-- Tag no-fasttest: iceberg metadata requires avro.

SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 0, async_insert = 0;
SET optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1;
SET max_threads = 1, max_insert_threads = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (a Int32, b Int32)
ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/iceberg_time_travel_renamed_sort_key/', 'Parquet')
ORDER BY a;
INSERT INTO t VALUES (0, 100), (1, 99), (2, 98);

ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;

-- the renames did not create a data snapshot. the only snapshot is sorted by `a`, while the current schema calls that field `b`.
SELECT a, b FROM t ORDER BY b LIMIT 1 SETTINGS iceberg_timestamp_ms = 9999999999999;
SELECT a, b FROM t ORDER BY b SETTINGS iceberg_timestamp_ms = 9999999999999;
SELECT a, b FROM t ORDER BY b LIMIT 1;

DROP TABLE t;

-- after the rename, the literal column `u.x` shadows the sort field `x` of tuple `u`.
CREATE TABLE t (`u.x` Int32, s Tuple(x Int32))
ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/iceberg_shadowed_sort_key/', 'Parquet')
ORDER BY s.x;
INSERT INTO t VALUES (100, tuple(0)), (99, tuple(1)), (98, tuple(2));
ALTER TABLE t RENAME COLUMN s TO u;
SELECT * FROM t ORDER BY `u.x` LIMIT 1;
DROP TABLE t;
