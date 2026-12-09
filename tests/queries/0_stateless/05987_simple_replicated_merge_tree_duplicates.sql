-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- A background merge would change the names of the parts that the test checks.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

SELECT 'The data is inserted into one replica, another replica does not fetch it';
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'The same data is inserted into the replica that does not have it: it is stored as the same part';
INSERT INTO r2 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

SELECT 'The same data is inserted into the replicas that have it: it is skipped';
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
INSERT INTO r2 VALUES (1, 'a'), (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'Other data is inserted as usual';
INSERT INTO r2 VALUES (3, 'c');
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
