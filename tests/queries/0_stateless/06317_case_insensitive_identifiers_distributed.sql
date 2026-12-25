-- Remote / distributed execution under `enable_case_insensitive_syntax`.
-- The initiator resolves and lower-cases the names, the generated query text reaches the shard, and the shard
-- applies the setting too, resolving it ignoring case. `prefer_localhost_replica = 0` forces real remote
-- execution so these exercise the shard path, not a local shortcut.

DROP TABLE IF EXISTS t_base;
DROP TABLE IF EXISTS t_ids;
DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_dist2;
DROP TABLE IF EXISTS lowt;
DROP VIEW IF EXISTS v_base;
DROP VIEW IF EXISTS vc;

SET enable_case_insensitive_syntax = 1;
SET prefer_localhost_replica = 0;

CREATE TABLE t_base (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_base VALUES (1, 'alice'), (2, 'bob');
CREATE TABLE t_ids (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_ids VALUES (1);
CREATE TABLE lowt (id UInt32, name String) ENGINE = MergeTree ORDER BY id;
INSERT INTO lowt VALUES (1, 'a'), (2, 'A');
CREATE TABLE t_dist AS t_base ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_base);
CREATE TABLE t_dist2 AS t_base ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_dist);
CREATE VIEW v_base AS SELECT Id, UserName FROM t_base;

SELECT '-- explicit mixed-case columns over Distributed and cluster()/remote()';
SELECT ID, username FROM t_dist ORDER BY id;
SELECT Id, UserName FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY Id;
SELECT id, USERNAME FROM remote('127.0.0.1', currentDatabase(), t_base) ORDER BY ID;

SELECT '-- SELECT * keeps the real column case in the header';
SELECT * FROM t_dist ORDER BY Id FORMAT TSVWithNames;
SELECT * FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY Id FORMAT TSVWithNames;

SELECT '-- WHERE / GROUP BY / ORDER BY / aggregate alias / unaliased expression';
SELECT Id, UserName FROM t_dist WHERE ID = 1 ORDER BY id;
SELECT UserName, count() AS Cnt FROM t_dist GROUP BY username ORDER BY Cnt, UserName;
SELECT Id AS X FROM t_dist ORDER BY x;
SELECT Id + 1 FROM t_dist ORDER BY 1;

SELECT '-- GLOBAL IN and GLOBAL JOIN with mixed-case keys';
SELECT Id, UserName FROM t_dist WHERE ID GLOBAL IN (SELECT id FROM t_ids) ORDER BY Id;
SELECT t.Id, t.UserName FROM t_dist AS t GLOBAL JOIN t_ids AS j ON t.id = j.ID ORDER BY t.Id;

SELECT '-- two-level Distributed over Distributed';
SELECT ID, username FROM t_dist2 ORDER BY id;
SELECT * FROM t_dist2 ORDER BY Id FORMAT TSVWithNames;

SELECT '-- parallel replicas: select-list alias in GROUP BY over a view';
SELECT UserName AS U, count() AS C FROM v_base GROUP BY u ORDER BY C, U
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1;

SELECT '-- parallel_replicas_custom_key: the key resolves ignoring case on the replica';
-- The custom key becomes part of the per-replica query; the replica applies the setting, so another case resolves too.
-- Replicas return partial counts, so aggregate on top for a deterministic total.
CREATE TABLE t_pr (Key UInt64, Val UInt64) ENGINE = MergeTree ORDER BY Key;
INSERT INTO t_pr SELECT number, number * 2 FROM numbers(1000);
SELECT sum(c) FROM (SELECT count() AS c FROM t_pr)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, serialize_query_plan = 0,
    parallel_replicas_custom_key = 'Key', parallel_replicas_mode = 'custom_key_sampling';
SELECT sum(c) FROM (SELECT count() AS c FROM t_pr)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, serialize_query_plan = 0,
    parallel_replicas_custom_key = 'Key', parallel_replicas_mode = 'custom_key_range';
SELECT sum(c) FROM (SELECT count() AS c FROM t_pr)
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, serialize_query_plan = 0,
    parallel_replicas_custom_key = 'key', parallel_replicas_mode = 'custom_key_sampling';

SELECT '-- a view() subquery inside cluster() is resolved on the shard';
-- The shard applies the setting, so the view body is resolved there ignoring case, whichever case the
-- mixed-case column is written in. `test_cluster_two_shards` reads `t_base` twice, so the count doubles.
SELECT count() FROM cluster('test_cluster_two_shards', view(SELECT Id FROM {CLICKHOUSE_DATABASE:Identifier}.t_base));
SELECT count() FROM cluster('test_cluster_two_shards', view(SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.t_base));

SELECT '-- distributed INSERT ... SELECT ships the original query text; the shard resolves identifiers ignoring case';
-- Source and destination share one cluster so parallel_distributed_insert_select ships the SELECT to each shard.
CREATE TABLE t_src (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_src VALUES (1, 'a'), (2, 'b');
CREATE TABLE t_src_dist AS t_src ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_src);
CREATE TABLE t_dst (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
CREATE TABLE t_dst_dist AS t_dst ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_dst);
INSERT INTO t_dst_dist SELECT Id, UserName FROM t_src_dist SETTINGS parallel_distributed_insert_select = 2;
SELECT count() FROM t_dst;
INSERT INTO t_dst_dist SELECT id, username FROM t_src_dist SETTINGS parallel_distributed_insert_select = 2;
SELECT count() FROM t_dst;

SELECT '-- the shard lower-cases result names and literals in them; the initiator maps them back by name';
-- `remote('127.0.0.2', ...)` is a remote shard whichever `prefer_localhost_replica` is; the local-plan
-- shard (`cluster(...)` with `prefer_localhost_replica = 1`) is covered by the block further below.
SET prefer_localhost_replica = 0;
SELECT s FROM cluster('test_shard_localhost', view(SELECT TOSTRING(number) AS s FROM numbers(2))) ORDER BY s;
SELECT * FROM remote('127.0.0.2', currentDatabase(), 'lowt') ORDER BY id FORMAT TSVWithNames;
SELECT toString(id), concat(name, 'ABC') FROM remote('127.0.0.2', currentDatabase(), 'lowt') ORDER BY id FORMAT TSVWithNames;
SELECT toString(id), count() FROM remote('127.0.0.{1,2}', currentDatabase(), 'lowt') GROUP BY id ORDER BY id;
SET prefer_localhost_replica = 1;
SELECT s FROM cluster('test_shard_localhost', view(SELECT TOSTRING(number) AS s FROM numbers(2))) ORDER BY s;
SELECT * FROM remote('127.0.0.2', currentDatabase(), 'lowt') ORDER BY id FORMAT TSVWithNames;
SELECT toString(id), concat(name, 'ABC') FROM remote('127.0.0.2', currentDatabase(), 'lowt') ORDER BY id FORMAT TSVWithNames;
SELECT toString(id), count() FROM remote('127.0.0.{1,2}', currentDatabase(), 'lowt') GROUP BY id ORDER BY id;
SET prefer_localhost_replica = 0;

SELECT '-- the local-plan shard (cluster + prefer_localhost_replica = 1) maps lower-cased names back';
-- A local plan stands in for the shard and lower-cases its result names; the names are mapped back
-- per header element, so a name present in both cases (`Id` from `*` and `id`) is not lost.
SET prefer_localhost_replica = 1;
SELECT * FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY Id FORMAT TSVWithNames;
SELECT toString(Id) FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY Id FORMAT TSVWithNames;
SELECT Id, * FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY 1 FORMAT TSVWithNames;
SELECT *, id FROM cluster('test_shard_localhost', currentDatabase(), t_base) ORDER BY 1 FORMAT TSVWithNames;
SET prefer_localhost_replica = 0;

SELECT '-- a JSON dynamic path keeps its written spelling through a shard';
-- The shard text carries the path inside one quoted part (`j.Abc`); the shard reads it as written, not lower-cased.
CREATE TABLE tj (id UInt32, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS enable_json_type = 1;
INSERT INTO tj VALUES (1, '{"Abc" : 1, "abc" : 2}');
CREATE TABLE tj2 (id UInt32, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS enable_json_type = 1;
INSERT INTO tj2 VALUES (1, '{"Abc" : 1}');
CREATE TABLE dj AS tj ENGINE = Distributed('test_shard_localhost', currentDatabase(), tj);
CREATE VIEW vj AS SELECT j.Abc AS a FROM dj;
-- remote shard: each dynamic path reads its own value (1 and 2), not the lower-cased one.
SELECT j.Abc FROM remote('127.0.0.2', currentDatabase(), tj);
SELECT j.abc FROM remote('127.0.0.2', currentDatabase(), tj);
-- two shards with a WHERE on the path: both rows match `Abc = 1`.
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), tj) WHERE j.Abc = 1;
-- local-plan shard over a table that has only `Abc`: reads 1, not NULL for the lower-cased `abc`.
SELECT j.Abc FROM cluster('test_shard_localhost', currentDatabase(), tj2) SETTINGS prefer_localhost_replica = 1;
-- stored view over a Distributed table: the path inside the view body reads as written through the shard.
SELECT * FROM vj;
-- a typed dynamic path also keeps its written type name through a shard.
SELECT j.Abc.:Int64 FROM cluster('test_shard_localhost', currentDatabase(), tj2);
SELECT j.abc FROM cluster('test_shard_localhost', currentDatabase(), tj) SETTINGS prefer_localhost_replica = 1;

SELECT '-- a stored view over a remote table is read as written on the shard too';
-- The view body resolves its colliding auto-aliases on the initiator; the resolved text reaches the shard,
-- which does not re-apply the setting to it, so it does not fail with `MULTIPLE_EXPRESSIONS_FOR_ALIAS`.
CREATE VIEW vc AS SELECT countIf(name = 'A'), countIf(name = 'a') FROM remote('127.0.0.2', currentDatabase(), 'lowt');
SELECT * FROM vc;
SELECT * FROM vc SETTINGS enable_case_insensitive_syntax = 0;

DROP VIEW vc;
DROP VIEW vj;
DROP TABLE dj;
DROP TABLE tj2;
DROP TABLE tj;
DROP TABLE t_dst_dist;
DROP TABLE t_dst;
DROP TABLE t_src_dist;
DROP TABLE t_src;
DROP TABLE t_pr;
DROP VIEW v_base;
DROP TABLE t_dist2;
DROP TABLE t_dist;
DROP TABLE lowt;
DROP TABLE t_ids;
DROP TABLE t_base;
