-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.
-- no-parallel, no-fasttest: the test enables a fail point.

-- A replica is registered as having an inserted part by the transaction that adds the part to the common set of parts.
-- The part is moved to its place on the replica before that, so the replica has the part even if the query fails right after the transaction,
-- and an INSERT that is repeated on another replica with a quorum counts on it rightfully.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

-- The first replica does not process its parts in background, and the second replica cannot fetch the part.
SYSTEM STOP REPLICATION QUEUES r1;
SYSTEM STOP FETCHES r2;

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_insert_fail_after_commit;
INSERT INTO r1 VALUES (1); -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_insert_fail_after_commit;
SELECT 'r1', count() FROM r1;

-- The second replica stores the data as the same part.
INSERT INTO r2 SETTINGS insert_quorum = 2, insert_quorum_timeout = 1000 VALUES (1);
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;
SELECT table, name, rows FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
