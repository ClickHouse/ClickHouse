-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test looks at the nodes of the table in Keeper.
-- no-parallel: the style check requires it for every test with `SYSTEM DROP`.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;
DROP TABLE IF EXISTS r3 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;

INSERT INTO r1 VALUES (1, 'a');
INSERT INTO r1 VALUES (2, 'b');
INSERT INTO r1 VALUES (3, 'c');
OPTIMIZE TABLE r1 FINAL;
ALTER TABLE r1 UPDATE value = 'x' WHERE key = 2 SETTINGS mutations_sync = 2;
INSERT INTO r1 VALUES (4, 'd');

SELECT 'A new replica obtains all data';
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'The structure of a new replica can be taken from Keeper';
CREATE TABLE r3 ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY key;
SYSTEM SYNC REPLICA r3;
SELECT 'r3', * FROM r3 ORDER BY key;

SELECT 'A replica that was detached obtains the changes after it is attached';
DETACH TABLE r2;
INSERT INTO r1 VALUES (5, 'e');
ALTER TABLE r3 DELETE WHERE key = 1 SETTINGS mutations_sync = 1;
OPTIMIZE TABLE r1 FINAL;
ATTACH TABLE r2;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'SYSTEM RESTART REPLICA';
SYSTEM RESTART REPLICA r2;
INSERT INTO r2 VALUES (10, 'restart');
SYSTEM SYNC REPLICA r1;
SELECT 'r1', * FROM r1 WHERE key = 10;
ALTER TABLE r1 DELETE WHERE key = 10 SETTINGS mutations_sync = 2;

SELECT 'A replica does not fetch parts while fetches are stopped';
SYSTEM STOP FETCHES r3;
INSERT INTO r1 VALUES (6, 'f');
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;
SELECT 'r3', count() FROM r3;
SYSTEM START FETCHES r3;
SYSTEM SYNC REPLICA r3;
SELECT 'r3', count() FROM r3;

SELECT 'The parts are the same on the replicas';
-- Merge the parts first, so that a background merge cannot change them while the replicas are compared.
OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 2;
SYSTEM SYNC REPLICA r2;
SYSTEM SYNC REPLICA r3;
SELECT uniqExact(parts) FROM (SELECT table, groupArray(name) AS parts FROM (SELECT table, name FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name) GROUP BY table);

SELECT 'SYSTEM DROP REPLICA';
SYSTEM DROP REPLICA 'r1' FROM TABLE r1; -- { serverError TABLE_WAS_NOT_DROPPED }
SYSTEM DROP REPLICA 'r3' FROM TABLE r1; -- { serverError TABLE_WAS_NOT_DROPPED }
DETACH TABLE r3 PERMANENTLY;
SYSTEM DROP REPLICA 'r3' FROM TABLE r1;
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/replicas' ORDER BY name;

SELECT 'The table is removed from Keeper along with its last replica';
DROP TABLE r1 SYNC;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() AND name = 't';
INSERT INTO r2 VALUES (7, 'g');
SELECT 'r2', count() FROM r2;
DROP TABLE r2 SYNC;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() AND name = 't';
