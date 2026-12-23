-- A new `CREATE TABLE ... AS remote(...)` or `AS remoteSecure(...)` without a column list is stored as a table of the
-- `Remote` or `RemoteSecure` engine, with the arguments of the call as values.

CREATE TABLE src (x UInt32, s String) ENGINE = MergeTree ORDER BY x;
INSERT INTO src VALUES (1, 'a'), (2, 'b');

CREATE TABLE t_remote AS remote('127.0.0.1', currentDatabase(), 'src');
CREATE TABLE t_qualified AS remote('127.0.0.1', currentDatabase() || '.src');
CREATE TABLE t_password AS remote('127.0.0.1', currentDatabase(), 'src', 'default', '');
CREATE TABLE t_sharding AS remote('127.0.0.1', currentDatabase(), 'src', x);
-- The `SETTINGS` of the call become the `SETTINGS` clause of the table.
CREATE TABLE t_settings AS remote('127.0.0.1', currentDatabase(), 'src', SETTINGS skip_unavailable_shards = 1);
CREATE TABLE t_function AS remote('127.0.0.1', numbers(3));
-- Only defined and attached again: a read could need TLS.
CREATE TABLE t_secure AS remoteSecure('127.0.0.1', currentDatabase(), 'src');

-- Stored as written: a query with a column list, a copy `AS` such a table, `cluster` and `clusterAllReplicas`.
CREATE TABLE t_list (x UInt32, s String) AS remote('127.0.0.1', currentDatabase(), 'src');
CREATE TABLE t_copy AS t_list;
CREATE TABLE t_cluster AS cluster('test_shard_localhost', currentDatabase(), 'src');
CREATE TABLE t_cluster_function AS cluster('test_shard_localhost', numbers(3));
CREATE TABLE t_all_replicas AS clusterAllReplicas('test_shard_localhost', currentDatabase(), 'src');
-- Also stored as written: a target that holds `view(SELECT ...)` or the `SETTINGS` of a nested function, at any depth.
-- The arguments of an engine have no syntax for them.
CREATE TABLE t_view AS remote('127.0.0.1', view(SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.src));
CREATE TABLE t_nested_settings AS remote('127.0.0.1', remote('127.0.0.1', currentDatabase(), 'src', SETTINGS skip_unavailable_shards = 1));
CREATE TABLE t_nested_view AS remote('127.0.0.1', remote('127.0.0.1', view(SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.src)));

SELECT name, replaceAll(create_table_query, currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;

-- The password is hidden in the engine form too.
SHOW CREATE TABLE t_password FORMAT TSVRaw;

-- The tables read the same as the functions.
SELECT * FROM t_remote ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', currentDatabase(), 'src') ORDER BY ALL;
SELECT * FROM t_qualified ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', currentDatabase() || '.src') ORDER BY ALL;
SELECT * FROM t_sharding ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', currentDatabase(), 'src', x) ORDER BY ALL;
SELECT * FROM t_settings ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', currentDatabase(), 'src', SETTINGS skip_unavailable_shards = 1) ORDER BY ALL;
SELECT * FROM t_function ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', numbers(3)) ORDER BY ALL;
SELECT * FROM t_view ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', view(SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.src)) ORDER BY ALL;
SELECT * FROM t_nested_view ORDER BY ALL;
SELECT * FROM remote('127.0.0.1', remote('127.0.0.1', view(SELECT x FROM {CLICKHOUSE_DATABASE:Identifier}.src))) ORDER BY ALL;

-- An `INSERT` into the engine's table is asynchronous by default.
SET distributed_foreground_insert = 1;
INSERT INTO t_remote VALUES (3, 'c');
SELECT count() FROM src;

DETACH TABLE t_remote;
ATTACH TABLE t_remote;
DETACH TABLE t_qualified;
ATTACH TABLE t_qualified;
DETACH TABLE t_password;
ATTACH TABLE t_password;
DETACH TABLE t_sharding;
ATTACH TABLE t_sharding;
DETACH TABLE t_settings;
ATTACH TABLE t_settings;
DETACH TABLE t_function;
ATTACH TABLE t_function;
DETACH TABLE t_secure;
ATTACH TABLE t_secure;
DETACH TABLE t_list;
ATTACH TABLE t_list;
DETACH TABLE t_copy;
ATTACH TABLE t_copy;
DETACH TABLE t_cluster;
ATTACH TABLE t_cluster;
DETACH TABLE t_cluster_function;
ATTACH TABLE t_cluster_function;
DETACH TABLE t_all_replicas;
ATTACH TABLE t_all_replicas;
DETACH TABLE t_view;
ATTACH TABLE t_view;
DETACH TABLE t_nested_settings;
ATTACH TABLE t_nested_settings;
DETACH TABLE t_nested_view;
ATTACH TABLE t_nested_view;

SELECT name, replaceAll(create_table_query, currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;

SELECT * FROM t_remote ORDER BY ALL;

-- A converted table queues an `INSERT` by default, as a typed `Remote` table does.
SYSTEM STOP DISTRIBUTED SENDS t_remote;
INSERT INTO t_remote SETTINGS distributed_foreground_insert = 0, prefer_localhost_replica = 0 VALUES (4, 'd');
SELECT 'queued', data_files > 0 FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_remote';
SELECT 'before_flush', count() FROM src;
SYSTEM FLUSH DISTRIBUTED t_remote;
SELECT 'after_flush', count() FROM src;

DROP TABLE t_remote;
DROP TABLE t_qualified;
DROP TABLE t_password;
DROP TABLE t_sharding;
DROP TABLE t_settings;
DROP TABLE t_function;
DROP TABLE t_secure;
DROP TABLE t_list;
DROP TABLE t_copy;
DROP TABLE t_cluster;
DROP TABLE t_cluster_function;
DROP TABLE t_all_replicas;
DROP TABLE t_view;
DROP TABLE t_nested_settings;
DROP TABLE t_nested_view;
DROP TABLE src;
