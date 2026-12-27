-- A read of a deserialized query plan carries no analyzed query, so it may only be routed straight to
-- a storage that does not need one. Reading a Merge table through a proxy that forwards its read used
-- to take that route and crash the server.

DROP TABLE IF EXISTS t_merge_proxy_alias;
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
-- The server creates `system.all_query_log` `AS merge(...)`, a `StorageTableFunctionProxy`, so its read is routed by
-- `StorageProxy` itself.
SYSTEM FLUSH LOGS query_log;
SELECT engine, create_table_query LIKE '% AS merge(%' FROM system.tables WHERE database = 'system' AND name = 'all_query_log';

SET serialize_query_plan = 1;

SELECT 'alias', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_alias);
SELECT 'buffer', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_buffer);
SELECT 'mv', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_mv);
SELECT 'table function proxy', count() > 0 FROM remote('127.0.0.2', system, all_query_log) WHERE event_date >= yesterday();

-- With these two on, the same read reaches an earlier unguarded dereference of the same null query.
SELECT 'alias, plan-based parallel replicas', sum(x)
FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_alias)
SETTINGS parallel_replicas_plan_based = 1, parallel_replicas_allow_merge_tables = 1;

-- A directly addressed Merge table was already routed correctly, by an exact type test that this
-- fix replaces; it has to keep working.
SELECT 'merge', sum(x) FROM remote('127.0.0.2', currentDatabase(), t_merge_proxy_merge);

DROP TABLE t_merge_proxy_alias;
DROP TABLE t_merge_proxy_buffer;
DROP VIEW t_merge_proxy_mv;
DROP TABLE t_merge_proxy_merge;
DROP TABLE t_merge_proxy_src;
