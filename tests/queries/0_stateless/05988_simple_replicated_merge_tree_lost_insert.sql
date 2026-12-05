-- Tags: zookeeper, no-shared-merge-tree, no-parallel, no-fasttest
-- no-shared-merge-tree: the test is about another table engine.
-- no-parallel, no-fasttest: the test enables a fail point.

-- A replica can stop right after it has committed the parts of an INSERT to Keeper and lose them: the data of an INSERT
-- is not synced to the disk by default. Then nobody has the data, and the INSERT that is repeated by the client must not be skipped as a duplicate.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

SELECT 'The INSERT is repeated on another replica';

-- The replica does not process its parts in background, so it does not find out by itself that it does not have the part.
SYSTEM STOP REPLICATION QUEUES r1;

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;
INSERT INTO r1 VALUES (1, 'a'); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;
SELECT 'r1', count() FROM r1;

INSERT INTO r2 VALUES (1, 'a');
SELECT 'r2', count() FROM r2;

SYSTEM START REPLICATION QUEUES r1;
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count() FROM r1;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

SELECT 'The INSERT is repeated on the same replica';

SYSTEM STOP REPLICATION QUEUES r1;

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;
INSERT INTO r1 VALUES (2, 'b'); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;
SELECT 'r1', count() FROM r1;

INSERT INTO r1 VALUES (2, 'b');
SELECT 'r1', count() FROM r1;

SYSTEM START REPLICATION QUEUES r1;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

SELECT 'The INSERT is not repeated: the part is removed from the common set of parts';

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;
INSERT INTO r1 VALUES (3, 'c'); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_lose_parts_after_commit;

SYSTEM SYNC REPLICA r1;
SYSTEM SYNC REPLICA r2;
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

-- The data can be inserted again.
INSERT INTO r2 VALUES (3, 'c');
SYSTEM SYNC REPLICA r1;
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
