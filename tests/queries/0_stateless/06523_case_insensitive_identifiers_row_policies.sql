-- Tags: no-darwin
-- no-darwin: the file system is case-insensitive, and the tables `Allowed` and `allowed` need separate metadata files.
-- A row policy is a stored definition: with `enable_case_insensitive_syntax` its names are still read as written,
-- on every path that reads the table, so the setting of the reader does not change which rows the policy shows.

-- A replica resolves the query text ignoring case too, so names that differ only in case collide there.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS base;
DROP TABLE IF EXISTS Allowed;
DROP TABLE IF EXISTS allowed;
DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS two;
DROP TABLE IF EXISTS al;
DROP VIEW IF EXISTS v;
DROP VIEW IF EXISTS v_nested;

CREATE TABLE t (id UInt32) ENGINE = Memory;
CREATE TABLE Allowed (id UInt32) ENGINE = Memory;
CREATE TABLE allowed (id UInt32) ENGINE = Memory;
CREATE TABLE base (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1), (2);
INSERT INTO base VALUES (1), (2);
INSERT INTO Allowed VALUES (1);
INSERT INTO allowed VALUES (2);

SET enable_case_insensitive_syntax = 1;

SELECT '-- the policy reads `Allowed`, not its lower-case sibling';
CREATE ROW POLICY 06523_t ON t USING id IN (SELECT id FROM Allowed) AS permissive TO ALL;
SELECT 'direct', id FROM t;
SELECT 'merge', id FROM merge(currentDatabase(), '^t$');
-- Next to a `Distributed` table a child of `merge` is planned from query text, whose `SETTINGS` clause turns the setting on again.
CREATE TABLE t_dist AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
SELECT 'merge, next to a Distributed table', arraySort(groupUniqArray(id)) FROM merge(currentDatabase(), '^t(_dist)?$')
SETTINGS enable_case_insensitive_syntax = 1, prefer_localhost_replica = 1; -- a remote shard would look for `Allowed` in its own current database
DROP TABLE t_dist;
DROP ROW POLICY 06523_t ON t;

SELECT '-- a policy on a view, also when parallel replicas get the query as text';
CREATE VIEW v AS SELECT id FROM base;
CREATE VIEW v_nested AS SELECT id FROM v;
CREATE ROW POLICY 06523_v ON v USING id IN (SELECT id FROM Allowed) AS permissive TO ALL;
SELECT 'view', id FROM v SETTINGS analyzer_inline_views = 0;
SELECT 'inlined view', id FROM v SETTINGS analyzer_inline_views = 1;
SELECT DISTINCT 'replicas', id FROM v
SETTINGS analyzer_inline_views = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0;
SELECT DISTINCT 'replicas, nested', id FROM v_nested
SETTINGS analyzer_inline_views = 1, enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0, parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0;
DROP ROW POLICY 06523_v ON v;

SELECT '-- a column in another case is not found, on every path';
CREATE TABLE one (Id UInt32) ENGINE = MergeTree ORDER BY Id;
INSERT INTO one VALUES (1), (2);
CREATE ROW POLICY 06523_one ON one USING ID = 1 AS permissive TO ALL;
SELECT * FROM one; -- { serverError UNKNOWN_IDENTIFIER }
SELECT * FROM merge(currentDatabase(), '^one$'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT count() FROM remote('127.0.0.2', currentDatabase(), one); -- { serverError UNKNOWN_IDENTIFIER }
DROP ROW POLICY 06523_one ON one;

SELECT '-- columns that differ only in case are not ambiguous in a policy';
CREATE TABLE two (Id UInt32, id UInt32, PROJECTION p (SELECT Id, id ORDER BY id)) ENGINE = MergeTree ORDER BY Id;
INSERT INTO two VALUES (1, 2), (2, 1);
CREATE ROW POLICY 06523_two ON two USING Id = 1 AS permissive TO ALL;
SELECT 'direct', * FROM two;
SELECT 'merge', * FROM merge(currentDatabase(), '^two$');
SELECT 'projection', * FROM mergeTreeProjection(currentDatabase(), 'two', 'p');
DROP ROW POLICY 06523_two ON two;

SELECT '-- an `ALIAS` column in a policy is read as written, also when the query itself reads the column';
CREATE TABLE al (id UInt32, j JSON, m Map(String, UInt32), path UInt32 ALIAS toUInt32(j.Abc), key UInt32 ALIAS m.key_Abc) ENGINE = MergeTree ORDER BY id;
INSERT INTO al (id, j, m) VALUES (1, '{"Abc" : 1, "abc" : 7}', {'Abc' : 1, 'abc' : 7}), (2, '{"Abc" : 7, "abc" : 1}', {'Abc' : 7, 'abc' : 1});
CREATE ROW POLICY 06523_al ON al USING path < 5 AS permissive TO ALL;
SELECT 'path', id FROM al;
SELECT 'path, also in the query', id FROM al WHERE path > 0;
ALTER ROW POLICY 06523_al ON al USING key < 5;
SELECT 'key', id FROM al;
SELECT 'key, also in the query', id FROM al WHERE key > 0;
DROP ROW POLICY 06523_al ON al;

DROP VIEW v_nested;
DROP VIEW v;
DROP TABLE al;
DROP TABLE two;
DROP TABLE one;
DROP TABLE allowed;
DROP TABLE Allowed;
DROP TABLE base;
DROP TABLE t;
