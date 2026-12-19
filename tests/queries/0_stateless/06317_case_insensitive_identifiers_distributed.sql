-- Remote / distributed execution under `enable_case_insensitive_identifiers`.
-- A shard or parallel-replica query is read as written: the initiator resolves and lower-cases the names, the
-- real names reach the shard, and the shard does not lower-case again. `prefer_localhost_replica = 0` forces
-- real remote execution so these exercise the shard path, not a local shortcut.

DROP TABLE IF EXISTS t_base;
DROP TABLE IF EXISTS t_ids;
DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_dist2;
DROP VIEW IF EXISTS v_base;

SET enable_case_insensitive_identifiers = 1;
SET prefer_localhost_replica = 0;

CREATE TABLE t_base (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_base VALUES (1, 'alice'), (2, 'bob');
CREATE TABLE t_ids (Id UInt64) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_ids VALUES (1);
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

SELECT '-- parallel_replicas_custom_key: the exact-case key works; another case fails on the replica';
-- The custom key becomes part of the per-replica query, read as written, so it must be in the real case.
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
    parallel_replicas_custom_key = 'key', parallel_replicas_mode = 'custom_key_sampling'; -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- a view() subquery inside cluster() is lower-cased on the initiator, then read as written on the shard';
-- The initiator lower-cases the body before shipping it, so a mixed-case column cannot be read on the shard
-- whatever case it is written in (a clear error, never a wrong result).
SELECT count() FROM cluster('test_cluster_two_shards', view(SELECT Id FROM {CLICKHOUSE_DATABASE:Identifier}.t_base)); -- { serverError UNKNOWN_IDENTIFIER }
SELECT count() FROM cluster('test_cluster_two_shards', view(SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.t_base)); -- { serverError UNKNOWN_IDENTIFIER }

SELECT '-- distributed INSERT ... SELECT ships the original query text: real-case identifiers work, a different case fails on the shard';
-- Source and destination share one cluster so parallel_distributed_insert_select ships the SELECT to each shard.
CREATE TABLE t_src (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
INSERT INTO t_src VALUES (1, 'a'), (2, 'b');
CREATE TABLE t_src_dist AS t_src ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_src);
CREATE TABLE t_dst (Id UInt64, UserName String) ENGINE = MergeTree ORDER BY Id;
CREATE TABLE t_dst_dist AS t_dst ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_dst);
INSERT INTO t_dst_dist SELECT Id, UserName FROM t_src_dist SETTINGS parallel_distributed_insert_select = 2;
SELECT count() FROM t_dst;
INSERT INTO t_dst_dist SELECT id, username FROM t_src_dist SETTINGS parallel_distributed_insert_select = 2; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_dst_dist;
DROP TABLE t_dst;
DROP TABLE t_src_dist;
DROP TABLE t_src;
DROP TABLE t_pr;
DROP VIEW v_base;
DROP TABLE t_dist2;
DROP TABLE t_dist;
DROP TABLE t_ids;
DROP TABLE t_base;
