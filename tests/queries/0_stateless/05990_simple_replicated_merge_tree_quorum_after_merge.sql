-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- The parts are merged only by the query below.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

SELECT 'A repeated insert waits for the quorum of the data that was inserted before';
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1, 'a');
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1, 'a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;
INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1, 'a');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'The quorum is reached if the part was merged, and another replica has only the source parts';
INSERT INTO r1 VALUES (2, 'b');
SYSTEM SYNC REPLICA r2;

-- The second replica has both parts, but it cannot obtain the result of their merge.
SYSTEM STOP FETCHES r2;
SYSTEM START MERGES r1;
OPTIMIZE TABLE r1 FINAL;

SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2, 'b');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SELECT 'The new data is on one replica only';
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (3, 'c'); -- { serverError UNKNOWN_STATUS_OF_INSERT }

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;
INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (3, 'c');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
