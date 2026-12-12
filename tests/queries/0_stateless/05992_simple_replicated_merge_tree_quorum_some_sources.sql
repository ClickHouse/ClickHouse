-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- A replica that has an inserted part has the inserted rows, even if the part was merged with a part that the replica does not have,
-- so the replica cannot produce the result of the merge. Such a replica counts for the quorum of that insert only.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- The parts are merged only by the queries below.
SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;

-- The second replica does not obtain the parts of the first one.
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1);
INSERT INTO r2 VALUES (2);
SYSTEM SYNC REPLICA r1;

SYSTEM START MERGES r1;
OPTIMIZE TABLE r1 FINAL;

SELECT 'The second replica has one of two source parts of the merge';
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

INSERT INTO r2 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2);
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2);
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1); -- { serverError UNKNOWN_STATUS_OF_INSERT }

SELECT 'The same after the result of the merge was merged again';
INSERT INTO r1 VALUES (3);
OPTIMIZE TABLE r1 FINAL;
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

INSERT INTO r2 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2);
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (3); -- { serverError UNKNOWN_STATUS_OF_INSERT }

SELECT 'The same after the result was mutated';
ALTER TABLE r1 DELETE WHERE key = 3 SETTINGS mutations_sync = 1;
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

INSERT INTO r2 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2);
INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1); -- { serverError UNKNOWN_STATUS_OF_INSERT }

SELECT 'All replicas have all rows';
SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2;
INSERT INTO r1 SETTINGS insert_quorum = 2 VALUES (1);
INSERT INTO r2 SETTINGS insert_quorum = 2 VALUES (2);
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;

SELECT 'A replica obtains a source part after the merge was assigned';

-- The first replica assigns merges, but it does not do them. The second replica does not do merges as well.
CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/s', 'r1') ORDER BY key
    SETTINGS always_fetch_merged_part = 1;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/s', 'r2') ORDER BY key;
SYSTEM STOP MERGES r2;

INSERT INTO r1 VALUES (1);
SYSTEM SYNC REPLICA r2;
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (2);
OPTIMIZE TABLE r1 FINAL SETTINGS alter_sync = 0;

INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (2); -- { serverError UNKNOWN_STATUS_OF_INSERT }

-- Nobody has the result of the merge, so the second replica fetches the source part that it does not have.
SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2 LIGHTWEIGHT;
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

INSERT INTO r1 SETTINGS insert_quorum = 2, insert_quorum_timeout = 10000 VALUES (2);

SYSTEM START MERGES r2;
SYSTEM SYNC REPLICA r2;
SYSTEM SYNC REPLICA r1;
SELECT table, count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
