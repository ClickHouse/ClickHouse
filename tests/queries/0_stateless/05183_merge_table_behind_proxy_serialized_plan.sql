-- A read of a deserialized query plan carries no analyzed query, so it may only be routed straight to
-- a storage that does not need one. Reading a Merge table through a proxy that forwards its read used
-- to take that route and crash the server.

DROP TABLE IF EXISTS t_merge_proxy_alias;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE IF EXISTS t_merge_proxy_buffer;
DROP VIEW IF EXISTS t_merge_proxy_mv;
DROP TABLE IF EXISTS t_merge_proxy_merge;
DROP TABLE IF EXISTS t_merge_proxy_src;

CREATE TABLE t_merge_proxy_src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_merge_proxy_src VALUES (1), (2);

CREATE TABLE t_merge_proxy_merge ENGINE = Merge(currentDatabase(), '^t_merge_proxy_src$');
CREATE TABLE t_merge_proxy_alias ENGINE = Alias(currentDatabase(), t_merge_proxy_merge);
CREATE TABLE t_merge_proxy_buffer (x UInt64)
    ENGINE = Buffer(currentDatabase(), t_merge_proxy_merge, 1, 100, 100, 10000, 1000000, 10000000, 100000000);
CREATE MATERIALIZED VIEW t_merge_proxy_mv TO t_merge_proxy_merge AS SELECT x FROM t_merge_proxy_src;
-- A table attached `AS` a table function is a `StorageTableFunctionProxy`, so its read is routed by `StorageProxy` itself.
-- A full `ATTACH` keeps the table function, and needs no `UUID` in a `Memory` database.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
SET send_logs_level = 'error'; -- The full `ATTACH` logs a warning
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_merge_proxy_table_function (x UInt64) AS merge(currentDatabase(), '^t_merge_proxy_src$');

SET serialize_query_plan = 1;

SELECT 'alias', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_alias);
SELECT 'buffer', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_buffer);
SELECT 'mv', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_mv);
SELECT 'table function proxy', sum(x) FROM remote('127.0.0.2', {CLICKHOUSE_DATABASE_1:String}, t_merge_proxy_table_function);

-- With these two on, the same read reaches an earlier unguarded dereference of the same null query.
SELECT 'alias, plan-based parallel replicas', sum(x)
FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_alias)
SETTINGS parallel_replicas_plan_based = 1, parallel_replicas_allow_merge_tables = 1;

-- A directly addressed Merge table was already routed correctly, by an exact type test that this
-- fix replaces; it has to keep working.
SELECT 'merge', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_merge);

DROP TABLE t_merge_proxy_alias;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t_merge_proxy_buffer;
DROP VIEW t_merge_proxy_mv;
DROP TABLE t_merge_proxy_merge;
DROP TABLE t_merge_proxy_src;
