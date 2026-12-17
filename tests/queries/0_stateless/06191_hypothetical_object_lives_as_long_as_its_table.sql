-- Tags: no-replicated-database
-- no-replicated-database: hypothetical objects are session-scoped, and a table of a Replicated database cannot be detached

-- A hypothetical index or projection lives as long as its table: only the UUID of the table matches it,
-- and the session forgets it once the catalog no longer has the table.

SELECT '--- index, ordinary table';
CREATE TABLE t_index (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
CREATE HYPOTHETICAL INDEX idx ON t_index (v) TYPE minmax;
DROP TABLE t_index SYNC;
SELECT count() FROM system.hypothetical_indexes;
CREATE TABLE t_index (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_index SELECT number, number FROM numbers(10);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM t_index WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP HYPOTHETICAL INDEX idx ON t_index; -- { serverError BAD_ARGUMENTS }
DROP HYPOTHETICAL INDEX IF EXISTS idx ON t_index;
CREATE HYPOTHETICAL INDEX idx ON t_index (v) TYPE minmax;
SELECT table, name FROM system.hypothetical_indexes WHERE database = currentDatabase();
RENAME TABLE t_index TO t_index_renamed;
SELECT table, name FROM system.hypothetical_indexes WHERE database = currentDatabase();
-- EXCHANGE keeps the UUIDs too, so each index moves with its table
CREATE TABLE t_index_other (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
CREATE HYPOTHETICAL INDEX idx_other ON t_index_other (v) TYPE minmax;
EXCHANGE TABLES t_index_renamed AND t_index_other;
SELECT table, name FROM system.hypothetical_indexes WHERE database = currentDatabase() ORDER BY name;
-- the index of the table that is still there stays
DROP TABLE t_index_renamed SYNC;
SELECT table, name FROM system.hypothetical_indexes WHERE database = currentDatabase();
-- the store is used while the table is detached, so it forgets the index
DETACH TABLE t_index_other;
SELECT count() FROM system.hypothetical_indexes;
ATTACH TABLE t_index_other;
SELECT count() FROM system.hypothetical_indexes;
DROP TABLE t_index_other;

SELECT '--- index, temporary table';
CREATE TEMPORARY TABLE tmp_index (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
CREATE HYPOTHETICAL INDEX idx ON tmp_index (v) TYPE minmax;
DROP TEMPORARY TABLE tmp_index;
CREATE TEMPORARY TABLE tmp_index (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
INSERT INTO tmp_index SELECT number, number FROM numbers(10);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM tmp_index WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP HYPOTHETICAL INDEX idx ON tmp_index; -- { serverError BAD_ARGUMENTS }
DROP HYPOTHETICAL INDEX IF EXISTS idx ON tmp_index;
CREATE HYPOTHETICAL INDEX idx ON tmp_index (v) TYPE minmax;
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM tmp_index WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP TEMPORARY TABLE tmp_index;

SELECT '--- projection, ordinary table';
CREATE TABLE t_projection (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE HYPOTHETICAL PROJECTION p ON t_projection (SELECT * ORDER BY v);
DROP TABLE t_projection SYNC;
SELECT count() FROM system.hypothetical_projections;
CREATE TABLE t_projection (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_projection SELECT number, number FROM numbers(10);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM t_projection WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP HYPOTHETICAL PROJECTION p ON t_projection; -- { serverError BAD_ARGUMENTS }
DROP HYPOTHETICAL PROJECTION IF EXISTS p ON t_projection;
CREATE HYPOTHETICAL PROJECTION p ON t_projection (SELECT * ORDER BY v);
SELECT table, name FROM system.hypothetical_projections WHERE database = currentDatabase();
RENAME TABLE t_projection TO t_projection_renamed;
SELECT table, name FROM system.hypothetical_projections WHERE database = currentDatabase();
-- EXCHANGE keeps the UUIDs too, so each projection moves with its table
CREATE TABLE t_projection_other (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE HYPOTHETICAL PROJECTION p_other ON t_projection_other (SELECT * ORDER BY v);
EXCHANGE TABLES t_projection_renamed AND t_projection_other;
SELECT table, name FROM system.hypothetical_projections WHERE database = currentDatabase() ORDER BY name;
-- the projection of the table that is still there stays
DROP TABLE t_projection_renamed SYNC;
SELECT table, name FROM system.hypothetical_projections WHERE database = currentDatabase();
-- the store is used while the table is detached, so it forgets the projection
DETACH TABLE t_projection_other;
SELECT count() FROM system.hypothetical_projections;
ATTACH TABLE t_projection_other;
SELECT count() FROM system.hypothetical_projections;
DROP TABLE t_projection_other;

SELECT '--- projection, temporary table';
CREATE TEMPORARY TABLE tmp_projection (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE HYPOTHETICAL PROJECTION p ON tmp_projection (SELECT * ORDER BY v);
DROP TEMPORARY TABLE tmp_projection;
CREATE TEMPORARY TABLE tmp_projection (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO tmp_projection SELECT number, number FROM numbers(10);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM tmp_projection WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP HYPOTHETICAL PROJECTION p ON tmp_projection; -- { serverError BAD_ARGUMENTS }
DROP HYPOTHETICAL PROJECTION IF EXISTS p ON tmp_projection;
CREATE HYPOTHETICAL PROJECTION p ON tmp_projection (SELECT * ORDER BY v);
SELECT explain FROM (EXPLAIN WHATIF SELECT * FROM tmp_projection WHERE v = 1) WHERE explain LIKE 'With %' OR explain LIKE '(none)%';
DROP TEMPORARY TABLE tmp_projection;

SELECT '--- index and projection, dropped database';
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
CREATE HYPOTHETICAL INDEX idx ON {CLICKHOUSE_DATABASE_1:Identifier}.t (v) TYPE minmax;
CREATE HYPOTHETICAL PROJECTION p ON {CLICKHOUSE_DATABASE_1:Identifier}.t (SELECT * ORDER BY v);
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
SELECT count() FROM system.hypothetical_indexes WHERE database = {CLICKHOUSE_DATABASE_1:String};
SELECT count() FROM system.hypothetical_projections WHERE database = {CLICKHOUSE_DATABASE_1:String};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS add_minmax_index_for_numeric_columns = 0;
DROP HYPOTHETICAL INDEX idx ON {CLICKHOUSE_DATABASE_1:Identifier}.t; -- { serverError BAD_ARGUMENTS }
DROP HYPOTHETICAL PROJECTION p ON {CLICKHOUSE_DATABASE_1:Identifier}.t; -- { serverError BAD_ARGUMENTS }
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
