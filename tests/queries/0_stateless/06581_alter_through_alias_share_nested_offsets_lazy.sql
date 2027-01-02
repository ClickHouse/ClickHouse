-- Tags: no-replicated-database
-- no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.

-- The table an `ALTER` lands on may not be loaded yet; its `share_nested_offsets` must still be used.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `n.a` Array(String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE TABLE t_alias ENGINE = Alias({CLICKHOUSE_DATABASE_1:String}, 't');

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ALTER TABLE t_alias ADD COLUMN n UInt32;

DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ALTER TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t RENAME COLUMN `n.a` TO m;

DESCRIBE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t SETTINGS describe_compact_output = 1;
DROP TABLE t_alias;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
