-- Tags: zookeeper, no-replicated-database
-- no-replicated-database: the test creates replicated tables with explicit ZooKeeper paths.

-- RESTORE with allow_different_table_def compares the SimpleAggregateFunction functions of the table definition
-- in the backup with those of the destination table.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS dst_max_2;
DROP TABLE IF EXISTS psrc;
DROP TABLE IF EXISTS pdst;
DROP TABLE IF EXISTS tsrc;
DROP TABLE IF EXISTS tdst;
DROP TABLE IF EXISTS dst_sum;
DROP TABLE IF EXISTS dst_plain;
DROP TABLE IF EXISTS src_plain;
DROP TABLE IF EXISTS dst_plain_to_max;
DROP TABLE IF EXISTS rsrc;
DROP TABLE IF EXISTS rdst_max;
DROP TABLE IF EXISTS rdst_sum;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_new;
DROP TABLE IF EXISTS t_existing;
DROP TABLE IF EXISTS ts_src;
DROP TABLE IF EXISTS ts_max;
DROP TABLE IF EXISTS ts_sum;

CREATE TABLE src (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO src VALUES (1, 10), (1, 20);
OPTIMIZE TABLE src FINAL;
BACKUP TABLE src TO Memory('b_src') FORMAT Null;

-- Another function: refused, nothing is restored.
CREATE TABLE dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE src AS dst_max FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT 'another function', count() FROM dst_max;

-- Another parameter: refused.
CREATE TABLE psrc (k UInt8, l SimpleAggregateFunction(groupArrayLastArray(2), Array(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO psrc VALUES (1, [1, 2]);
BACKUP TABLE psrc TO Memory('b_psrc') FORMAT Null;
CREATE TABLE pdst (k UInt8, l SimpleAggregateFunction(groupArrayLastArray(3), Array(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE psrc AS pdst FROM Memory('b_psrc') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT 'another parameter', count() FROM pdst;

-- Another function of a tuple element: refused.
CREATE TABLE tsrc (k UInt8, t Tuple(a SimpleAggregateFunction(sum, UInt64), b UInt8)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO tsrc VALUES (1, (10, 1));
BACKUP TABLE tsrc TO Memory('b_tsrc') FORMAT Null;
CREATE TABLE tdst (k UInt8, t Tuple(a SimpleAggregateFunction(max, UInt64), b UInt8)) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE tsrc AS tdst FROM Memory('b_tsrc') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT 'tuple element', count() FROM tdst;

-- The same function in another definition.
CREATE TABLE dst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k SETTINGS index_granularity = 4096;
RESTORE TABLE src AS dst_sum FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO dst_sum VALUES (1, 25);
OPTIMIZE TABLE dst_sum FINAL;
SELECT 'same function', * FROM dst_sum;

-- A plain type on either side.
CREATE TABLE dst_plain (k UInt8, s UInt64) ENGINE = MergeTree ORDER BY k;
RESTORE TABLE src AS dst_plain FROM Memory('b_src') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT 'plain destination', * FROM dst_plain;

CREATE TABLE src_plain (k UInt8, s UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_plain VALUES (1, 10), (1, 20);
BACKUP TABLE src_plain TO Memory('b_src_plain') FORMAT Null;
CREATE TABLE dst_plain_to_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
RESTORE TABLE src_plain AS dst_plain_to_max FROM Memory('b_src_plain') SETTINGS allow_different_table_def = 1 FORMAT Null;
OPTIMIZE TABLE dst_plain_to_max FINAL;
SELECT 'plain backup', * FROM dst_plain_to_max;

-- No data is restored.
RESTORE TABLE src AS dst_max FROM Memory('b_src') SETTINGS allow_different_table_def = 1, structure_only = 1 FORMAT Null;
SELECT 'structure only', count() FROM dst_max;

-- restore_replicated_merge_tree_to_shared_merge_tree skips the comparison of the definitions too.
CREATE TABLE dst_max_2 (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
SET restore_replicated_merge_tree_to_shared_merge_tree = 1;
RESTORE TABLE src AS dst_max_2 FROM Memory('b_src') FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SET restore_replicated_merge_tree_to_shared_merge_tree = 0;
SELECT 'restore_replicated_merge_tree_to_shared_merge_tree', count() FROM dst_max_2;

-- ReplicatedAggregatingMergeTree.
CREATE TABLE rsrc (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/rsrc', 'r1') ORDER BY k;
INSERT INTO rsrc VALUES (1, 10), (1, 20);
OPTIMIZE TABLE rsrc FINAL;
BACKUP TABLE rsrc TO Memory('b_rsrc') FORMAT Null;

CREATE TABLE rdst_max (k UInt8, s SimpleAggregateFunction(max, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/rdst_max', 'r1') ORDER BY k;
RESTORE TABLE rsrc AS rdst_max FROM Memory('b_rsrc') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
SELECT 'replicated, another function', count() FROM rdst_max;

CREATE TABLE rdst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/rdst_sum', 'r1') ORDER BY k SETTINGS index_granularity = 4096;
RESTORE TABLE rsrc AS rdst_sum FROM Memory('b_rsrc') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO rdst_sum VALUES (1, 25);
OPTIMIZE TABLE rdst_sum FINAL;
SELECT 'replicated, same function', * FROM rdst_sum;

-- The parts of a table keep the previous function after a change through a plain type, and the table still restores.
CREATE TABLE t (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 10);
INSERT INTO t VALUES (1, 20);
ALTER TABLE t MODIFY COLUMN s UInt64;
ALTER TABLE t MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
SELECT 'part types', type, count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't' AND column = 's' AND active GROUP BY type;
BACKUP TABLE t TO Memory('b_t') FORMAT Null;

RESTORE TABLE t AS t_new FROM Memory('b_t') FORMAT Null;
SELECT 'own table, created', max(s) FROM t_new;

CREATE TABLE t_existing (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k SETTINGS index_granularity = 4096;
SYSTEM STOP MERGES t_existing;
RESTORE TABLE t AS t_existing FROM Memory('b_t') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT 'own table, existing', * FROM t_existing ORDER BY s;

-- The data of a TimeSeries table is restored into its inner tables.
SET enable_time_series_table = 1;
CREATE TABLE ts_src ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 600, recent_samples_ttl_seconds = 0
SAMPLES INNER COLUMNS (extra SimpleAggregateFunction(sum, UInt64) DEFAULT 10);
INSERT INTO ts_src (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(100, 3), 1.)]);
BACKUP TABLE ts_src TO Memory('b_ts') FORMAT Null;

CREATE TABLE ts_max ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 600, recent_samples_ttl_seconds = 0
SAMPLES INNER COLUMNS (extra SimpleAggregateFunction(max, UInt64) DEFAULT 10);
RESTORE TABLE ts_src AS ts_max FROM Memory('b_ts') SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
-- Parallel replicas are disabled for the queries with `timeSeriesSamples`: the initiator sends its argument to the replicas
-- unqualified, so they look the table up in the `default` database, see https://github.com/ClickHouse/ClickHouse/issues/118130.
SELECT 'time series, another function', count() FROM timeSeriesSamples(ts_max) SETTINGS enable_parallel_replicas = 0;

CREATE TABLE ts_sum ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 600, recent_samples_ttl_seconds = 0
SAMPLES INNER COLUMNS (extra SimpleAggregateFunction(sum, UInt64) DEFAULT 10);
RESTORE TABLE ts_src AS ts_sum FROM Memory('b_ts') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO ts_sum (metric_name, tags, samples) VALUES ('m', map('env', 'prod'), [(toDateTime64(101, 3), 2.)]);
SELECT 'time series, same function', extra FROM timeSeriesSamples(ts_sum) FINAL SETTINGS enable_parallel_replicas = 0;

DROP TABLE src;
DROP TABLE dst_max;
DROP TABLE dst_max_2;
DROP TABLE psrc;
DROP TABLE pdst;
DROP TABLE tsrc;
DROP TABLE tdst;
DROP TABLE dst_sum;
DROP TABLE dst_plain;
DROP TABLE src_plain;
DROP TABLE dst_plain_to_max;
DROP TABLE rsrc;
DROP TABLE rdst_max;
DROP TABLE rdst_sum;
DROP TABLE t;
DROP TABLE t_new;
DROP TABLE t_existing;
DROP TABLE ts_src;
DROP TABLE ts_max;
DROP TABLE ts_sum;
