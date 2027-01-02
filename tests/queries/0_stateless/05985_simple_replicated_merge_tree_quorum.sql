-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

SELECT 'An insert with quorum returns when the data is on both replicas';
INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1, 'a');
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

INSERT INTO r2 SETTINGS insert_quorum = 'auto' VALUES (2, 'b');
SELECT 'r1', * FROM r1 ORDER BY key;
SELECT 'r2', * FROM r2 ORDER BY key;

SELECT 'Not enough replicas';
INSERT INTO r1 SETTINGS insert_quorum = 3 VALUES (3, 'c'); -- { serverError TOO_FEW_LIVE_REPLICAS }
SELECT 'r1', count() FROM r1;

SELECT 'The quorum is not reached while another replica cannot fetch the data';
SYSTEM STOP FETCHES r2;
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (4, 'd'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
