-- Tags: no-parallel, no-replicated-database, no-shared-merge-tree
-- no-parallel: `SYSTEM STOP MERGES` and `SYSTEM START MERGES` without a table apply to every table of the server.
-- no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
-- no-shared-merge-tree: the table engine is replaced.

-- A global `SYSTEM STOP MERGES` does not load the tables of a database with `lazy_load_tables`, but the merges
-- of such a table must stay stopped when it is loaded later, until `SYSTEM START MERGES`.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.u (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (2);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.u VALUES (1);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.u VALUES (2);

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier} SYNC;
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

SYSTEM STOP MERGES;
SELECT 'stopped', name, is_loaded FROM system.tables WHERE database = {CLICKHOUSE_DATABASE_1:String} ORDER BY name;

-- Loaded after the stop: the merges are stopped.
OPTIMIZE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t FINAL; -- { serverError ABORTED }
SELECT 'parts', table, count() FROM system.parts WHERE database = {CLICKHOUSE_DATABASE_1:String} AND active GROUP BY table ORDER BY table;

SYSTEM START MERGES;
SELECT 'started', name, is_loaded FROM system.tables WHERE database = {CLICKHOUSE_DATABASE_1:String} ORDER BY name;

-- One loaded while stopped and one not loaded at all: both merge after the start.
OPTIMIZE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t FINAL;
OPTIMIZE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.u FINAL;
SELECT 'parts', table, count() FROM system.parts WHERE database = {CLICKHOUSE_DATABASE_1:String} AND active GROUP BY table ORDER BY table;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
