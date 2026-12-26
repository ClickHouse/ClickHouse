-- Tags: no-replicated-database
-- Tag no-replicated-database: re-attaches an `Atomic` database with `lazy_load_tables`.

-- With share_nested_offsets = 0, `n` does not resolve through the lazy stand-in of a table either.

SET flatten_nested = 1;

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.l0 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.l1 (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.l0 VALUES (1, [3, 4], ['x', 'y']);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.l1 VALUES (1, [3, 4], ['x', 'y']);
DETACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT n FROM {CLICKHOUSE_DATABASE_1:Identifier}.l0; -- { serverError UNKNOWN_IDENTIFIER }
SELECT n FROM {CLICKHOUSE_DATABASE_1:Identifier}.l1;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
