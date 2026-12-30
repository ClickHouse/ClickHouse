-- Tags: use-rocksdb, no-fasttest, no-ordinary-database
-- Tag no-fasttest: rocksdb engine is not enabled in fasttest build (ENABLE_LIBRARIES=0)

-- EmbeddedRocksDB used to back up only table metadata, silently dropping all data on restore.
-- See https://github.com/ClickHouse/ClickHouse/issues/109213

-- The cases below drop a table and then restore into the same name. A DROP of a table that holds
-- data on disk is silently ignored when this probability is non-zero, which the stress runner sets,
-- and the following RESTORE would then take the already-exists path instead.
SET ignore_drop_queries_probability = 0;

-- The cases below need exact and current row counts.
SET optimize_trivial_approximate_count_query = 0, use_query_cache = 0;

DROP TABLE IF EXISTS 04401_rocksdb SYNC;

CREATE TABLE 04401_rocksdb (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO 04401_rocksdb SELECT number, 'val_' || toString(number) FROM numbers(1000);

BACKUP TABLE 04401_rocksdb TO Memory('04401_rocksdb_backup') FORMAT Null;

DROP TABLE 04401_rocksdb SYNC;
RESTORE TABLE 04401_rocksdb FROM Memory('04401_rocksdb_backup') FORMAT Null;

-- Data must survive the round-trip.
SELECT count(), sum(k), sum(cityHash64(v)) FROM 04401_rocksdb;

-- Restoring into a non-empty table is rejected unless allow_non_empty_tables is set.
RESTORE TABLE 04401_rocksdb FROM Memory('04401_rocksdb_backup') FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }

DROP TABLE 04401_rocksdb SYNC;

-- Multi-column primary key and complex value types round-trip too (raw key/value bytes are copied verbatim).
DROP TABLE IF EXISTS 04401_rocksdb_mc SYNC;

CREATE TABLE 04401_rocksdb_mc (a UInt32, b String, v Nullable(String), arr Array(UInt32)) ENGINE = EmbeddedRocksDB PRIMARY KEY (a, b);
INSERT INTO 04401_rocksdb_mc VALUES (1, 'x', 'a', [1, 2, 3]), (2, 'y', NULL, []), (3, 'z', 'c', [9]);

BACKUP TABLE 04401_rocksdb_mc TO Memory('04401_rocksdb_mc_backup') FORMAT Null;

DROP TABLE 04401_rocksdb_mc SYNC;
RESTORE TABLE 04401_rocksdb_mc FROM Memory('04401_rocksdb_mc_backup') FORMAT Null;

SELECT a, b, v, arr FROM 04401_rocksdb_mc ORDER BY a, b;

-- An empty table backs up and restores without error.
DROP TABLE IF EXISTS 04401_rocksdb_empty SYNC;

CREATE TABLE 04401_rocksdb_empty (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
BACKUP TABLE 04401_rocksdb_empty TO Memory('04401_rocksdb_empty_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_empty SYNC;
RESTORE TABLE 04401_rocksdb_empty FROM Memory('04401_rocksdb_empty_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_empty;

DROP TABLE 04401_rocksdb_mc SYNC;
DROP TABLE 04401_rocksdb_empty SYNC;

-- A backup that carries no data.bin (an old metadata-only backup from before this fix, or a
-- structure_only backup) must fail the data restore instead of silently recreating an empty table
-- (that silent empty restore is exactly the #109213 data loss). A structure_only backup is the
-- deterministic way to produce such a data-less backup here.
DROP TABLE IF EXISTS 04401_rocksdb_meta SYNC;

CREATE TABLE 04401_rocksdb_meta (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO 04401_rocksdb_meta SELECT number, 'v_' || toString(number) FROM numbers(100);
BACKUP TABLE 04401_rocksdb_meta TO Memory('04401_rocksdb_meta_backup') SETTINGS structure_only = true FORMAT Null;
DROP TABLE 04401_rocksdb_meta SYNC;
RESTORE TABLE 04401_rocksdb_meta FROM Memory('04401_rocksdb_meta_backup') FORMAT Null; -- { serverError CANNOT_RESTORE_TABLE }
-- A structure_only restore of the same backup is still allowed (it does not touch data).
RESTORE TABLE 04401_rocksdb_meta FROM Memory('04401_rocksdb_meta_backup') SETTINGS structure_only = true FORMAT Null;
SELECT count() FROM 04401_rocksdb_meta;

DROP TABLE 04401_rocksdb_meta SYNC;

-- A TTL table preserves the original per-row expiration across a backup/restore.
-- The backup keeps the raw RocksDB value with its trailing creation timestamp (read/written via
-- GetRootDB so the DBWithTTL wrapper does not strip it on backup nor refresh it on restore).
-- The rows are inserted with ttl = 1s, so after a > 1s pause they are expired; OPTIMIZE runs the
-- TTL compaction filter and must drop them. If restore had reset the timestamps, the rows would
-- survive OPTIMIZE (the bug this guards against).
DROP TABLE IF EXISTS 04401_rocksdb_ttl SYNC;

CREATE TABLE 04401_rocksdb_ttl (k UInt64, v String) ENGINE = EmbeddedRocksDB(1) PRIMARY KEY k;
INSERT INTO 04401_rocksdb_ttl VALUES (1, 'a'), (2, 'b');
BACKUP TABLE 04401_rocksdb_ttl TO Memory('04401_rocksdb_ttl_backup') FORMAT Null;
SELECT sleep(3);
DROP TABLE 04401_rocksdb_ttl SYNC;
RESTORE TABLE 04401_rocksdb_ttl FROM Memory('04401_rocksdb_ttl_backup') FORMAT Null;
OPTIMIZE TABLE 04401_rocksdb_ttl;
-- Expired rows are dropped because their original timestamps were preserved.
SELECT count() FROM 04401_rocksdb_ttl;

DROP TABLE 04401_rocksdb_ttl SYNC;

-- A larger table restores correctly through the incremental WriteBatch flush (the restore no longer
-- buffers the whole table in a single batch). The raw payload here exceeds the flush threshold, so
-- more than one batch is written.
DROP TABLE IF EXISTS 04401_rocksdb_big SYNC;

CREATE TABLE 04401_rocksdb_big (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO 04401_rocksdb_big SELECT number, repeat('x', 500) FROM numbers(200000);
BACKUP TABLE 04401_rocksdb_big TO Memory('04401_rocksdb_big_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_big SYNC;
RESTORE TABLE 04401_rocksdb_big FROM Memory('04401_rocksdb_big_backup') FORMAT Null;
SELECT count(), sum(k) FROM 04401_rocksdb_big;

DROP TABLE 04401_rocksdb_big SYNC;

-- A backup that leaves out the data of a table (EXCEPT DATA FROM TABLE) restores that table empty,
-- and the other tables of the same RESTORE still get their data.
DROP TABLE IF EXISTS 04401_rocksdb_except SYNC;
DROP TABLE IF EXISTS 04401_rocksdb_except_mt SYNC;

CREATE TABLE 04401_rocksdb_except (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
CREATE TABLE 04401_rocksdb_except_mt (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO 04401_rocksdb_except VALUES (1, 'a'), (2, 'b'), (3, 'c');
INSERT INTO 04401_rocksdb_except_mt VALUES (1), (2), (3);
BACKUP TABLE 04401_rocksdb_except EXCEPT DATA FROM TABLE 04401_rocksdb_except, TABLE 04401_rocksdb_except_mt TO Memory('04401_rocksdb_except_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_except SYNC;
DROP TABLE 04401_rocksdb_except_mt SYNC;
RESTORE TABLE 04401_rocksdb_except, TABLE 04401_rocksdb_except_mt FROM Memory('04401_rocksdb_except_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_except;
SELECT count() FROM 04401_rocksdb_except_mt;

-- Such a backup has no data to restore, so restoring it into a non-empty table keeps the rows, like for MergeTree.
INSERT INTO 04401_rocksdb_except VALUES (10, 'x'), (11, 'y');
RESTORE TABLE 04401_rocksdb_except FROM Memory('04401_rocksdb_except_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_except;

DROP TABLE 04401_rocksdb_except SYNC;
DROP TABLE 04401_rocksdb_except_mt SYNC;

-- The same for a materialized view with an inner EmbeddedRocksDB table.
DROP TABLE IF EXISTS 04401_rocksdb_mv SYNC;
DROP TABLE IF EXISTS 04401_rocksdb_mv_src SYNC;

CREATE TABLE 04401_rocksdb_mv_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW 04401_rocksdb_mv ENGINE = EmbeddedRocksDB PRIMARY KEY k AS SELECT k, v FROM 04401_rocksdb_mv_src;
INSERT INTO 04401_rocksdb_mv_src VALUES (1, 'a'), (2, 'b');
BACKUP TABLE 04401_rocksdb_mv_src, TABLE 04401_rocksdb_mv EXCEPT DATA FROM TABLE 04401_rocksdb_mv TO Memory('04401_rocksdb_mv_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_mv SYNC;
DROP TABLE 04401_rocksdb_mv_src SYNC;
RESTORE TABLE 04401_rocksdb_mv_src, TABLE 04401_rocksdb_mv FROM Memory('04401_rocksdb_mv_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_mv;
SELECT count() FROM 04401_rocksdb_mv_src;

DROP TABLE 04401_rocksdb_mv SYNC;
DROP TABLE 04401_rocksdb_mv_src SYNC;

-- The same for an APPEND refreshable materialized view with an inner EmbeddedRocksDB table.
DROP TABLE IF EXISTS 04401_rocksdb_rmv SYNC;

CREATE MATERIALIZED VIEW 04401_rocksdb_rmv REFRESH EVERY 1 YEAR APPEND ENGINE = EmbeddedRocksDB PRIMARY KEY k EMPTY
    AS SELECT number AS k, toString(number) AS v FROM numbers(3);
INSERT INTO 04401_rocksdb_rmv VALUES (10, 'x');
SELECT count() FROM 04401_rocksdb_rmv WHERE k = 10;
BACKUP TABLE 04401_rocksdb_rmv EXCEPT DATA FROM TABLE 04401_rocksdb_rmv TO Memory('04401_rocksdb_rmv_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_rmv SYNC;
RESTORE TABLE 04401_rocksdb_rmv FROM Memory('04401_rocksdb_rmv_backup') FORMAT Null;
-- A refresh may run after the restore, but it does not add this row.
SELECT count() FROM 04401_rocksdb_rmv WHERE k = 10;

DROP TABLE 04401_rocksdb_rmv SYNC;

-- The same for a TimeSeries table with an inner EmbeddedRocksDB target.
DROP TABLE IF EXISTS 04401_rocksdb_ts SYNC;

SET allow_experimental_time_series_table = 1;
CREATE TABLE 04401_rocksdb_ts ENGINE = TimeSeries METRIC FAMILIES ENGINE = EmbeddedRocksDB PRIMARY KEY metric_family;
INSERT INTO FUNCTION timeSeriesMetricFamilies(currentDatabase(), '04401_rocksdb_ts') VALUES ('f', 'gauge', 'u', 'h');
SELECT count() FROM timeSeriesMetricFamilies(currentDatabase(), '04401_rocksdb_ts');
BACKUP TABLE 04401_rocksdb_ts EXCEPT DATA FROM TABLE 04401_rocksdb_ts TO Memory('04401_rocksdb_ts_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_ts SYNC;
RESTORE TABLE 04401_rocksdb_ts FROM Memory('04401_rocksdb_ts_backup') FORMAT Null;
SELECT count() FROM timeSeriesMetricFamilies(currentDatabase(), '04401_rocksdb_ts');

DROP TABLE 04401_rocksdb_ts SYNC;

-- A plain BACKUP leaves out the data of the TO target of a refreshable materialized view without APPEND. Restoring
-- the target on its own, so that no refresh can run, gives an empty table.
DROP TABLE IF EXISTS 04401_rocksdb_rmv_replace SYNC;
DROP TABLE IF EXISTS 04401_rocksdb_rmv_target SYNC;

CREATE TABLE 04401_rocksdb_rmv_target (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
CREATE MATERIALIZED VIEW 04401_rocksdb_rmv_replace REFRESH EVERY 1 YEAR TO 04401_rocksdb_rmv_target EMPTY
    AS SELECT number AS k, toString(number) AS v FROM numbers(3);
INSERT INTO 04401_rocksdb_rmv_target VALUES (7, 'x');
BACKUP TABLE 04401_rocksdb_rmv_replace, TABLE 04401_rocksdb_rmv_target TO Memory('04401_rocksdb_rmv_replace_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_rmv_replace SYNC;
DROP TABLE 04401_rocksdb_rmv_target SYNC;
RESTORE TABLE 04401_rocksdb_rmv_target FROM Memory('04401_rocksdb_rmv_replace_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_rmv_target;

DROP TABLE 04401_rocksdb_rmv_target SYNC;

-- Such a backup can also be restored into an existing table of another engine, which keeps its rows.
DROP TABLE IF EXISTS 04401_rocksdb_xeng_src SYNC;
DROP TABLE IF EXISTS 04401_rocksdb_xeng_dst SYNC;

CREATE TABLE 04401_rocksdb_xeng_src (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
CREATE TABLE 04401_rocksdb_xeng_dst (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO 04401_rocksdb_xeng_src VALUES (1, 'a'), (2, 'b');
INSERT INTO 04401_rocksdb_xeng_dst VALUES (5, 'e');
BACKUP TABLE 04401_rocksdb_xeng_src EXCEPT DATA FROM TABLE 04401_rocksdb_xeng_src TO Memory('04401_rocksdb_xeng_backup') FORMAT Null;
RESTORE TABLE 04401_rocksdb_xeng_src AS 04401_rocksdb_xeng_dst FROM Memory('04401_rocksdb_xeng_backup') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT count() FROM 04401_rocksdb_xeng_dst;

DROP TABLE 04401_rocksdb_xeng_src SYNC;
DROP TABLE 04401_rocksdb_xeng_dst SYNC;

-- The same for a TimeSeries table with an inner EmbeddedRocksDB target.
DROP TABLE IF EXISTS 04401_rocksdb_ts_xeng_src SYNC;
DROP TABLE IF EXISTS 04401_rocksdb_ts_xeng_dst SYNC;

CREATE TABLE 04401_rocksdb_ts_xeng_src ENGINE = TimeSeries METRIC FAMILIES ENGINE = EmbeddedRocksDB PRIMARY KEY metric_family;
CREATE TABLE 04401_rocksdb_ts_xeng_dst (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO 04401_rocksdb_ts_xeng_dst VALUES (5);
BACKUP TABLE 04401_rocksdb_ts_xeng_src EXCEPT DATA FROM TABLE 04401_rocksdb_ts_xeng_src TO Memory('04401_rocksdb_ts_xeng_backup') FORMAT Null;
RESTORE TABLE 04401_rocksdb_ts_xeng_src AS 04401_rocksdb_ts_xeng_dst FROM Memory('04401_rocksdb_ts_xeng_backup') SETTINGS allow_different_table_def = 1 FORMAT Null;
SELECT count() FROM 04401_rocksdb_ts_xeng_dst;

DROP TABLE 04401_rocksdb_ts_xeng_src SYNC;
DROP TABLE 04401_rocksdb_ts_xeng_dst SYNC;

-- The same for a table that is not loaded yet when it is backed up.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE 04401_rocksdb_lazy (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO 04401_rocksdb_lazy VALUES (1, 'a'), (2, 'b');
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = '04401_rocksdb_lazy';
BACKUP TABLE 04401_rocksdb_lazy EXCEPT DATA FROM TABLE 04401_rocksdb_lazy TO Memory('04401_rocksdb_lazy_backup') FORMAT Null;
DROP TABLE 04401_rocksdb_lazy SYNC;
RESTORE TABLE 04401_rocksdb_lazy FROM Memory('04401_rocksdb_lazy_backup') FORMAT Null;
SELECT count() FROM 04401_rocksdb_lazy;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
