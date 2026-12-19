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

-- Note: a `view()` subquery shipped to a shard via `remote()` / `cluster()` is read as written on the shard
-- (the initiator lower-cases the subquery, its own scope, before shipping it), so a mixed-case identifier inside
-- it that differs from the real column case fails with a clear error there, never a wrong result. This is a
-- documented limitation of `enable_case_insensitive_identifiers`; it is not asserted here because the exact
-- error (unknown identifier vs unknown table) depends on how the shipped subquery qualifies its tables.

DROP VIEW v_base;
DROP TABLE t_dist2;
DROP TABLE t_dist;
DROP TABLE t_ids;
DROP TABLE t_base;
