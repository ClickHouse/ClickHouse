-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- A replica that is dropped and created again with the same name does not have the data of the replica that existed before,
-- so an insert with a quorum must not count on it.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- The parts are merged only by the query below.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

INSERT INTO r1 VALUES (1, 'a');
INSERT INTO r1 VALUES (2, 'b');
SYSTEM SYNC REPLICA r2;

SELECT 'The second replica has the source parts of the merged part';
-- It cannot obtain the result of the merge, and the entry of the result tells that the replica has the rows.
SYSTEM STOP FETCHES r2;
SYSTEM START MERGES r1;
OPTIMIZE TABLE r1 FINAL;

SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (1, 'a');

SELECT 'The replica is created again with the same name';
DROP TABLE r2 SYNC;
-- The new replica cannot fetch the part.
SYSTEM STOP REPLICATED SENDS r1;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1, 'a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SYSTEM START REPLICATED SENDS r1;
SYSTEM SYNC REPLICA r2;
INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1, 'a');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
