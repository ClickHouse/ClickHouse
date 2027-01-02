-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-parallel, no-fasttest
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.
-- no-parallel, no-fasttest: the test enables a fail point.

-- An INSERT with a quorum adds its parts to the common set of parts, and then it waits for the replicas.
-- If the connection with Keeper is lost while it is waiting, the data is already inserted,
-- so the status of the INSERT is unknown, and it is not reported as a failure of a request to Keeper.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

SET insert_quorum = 2;

SELECT 'The connection is lost while a new INSERT is waiting for the quorum';

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum;
INSERT INTO r1 VALUES (1, 'a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum;

-- The data is inserted, and the other replica gets it.
SELECT 'r1', count() FROM r1;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;

SELECT 'The connection is lost while a repeated INSERT is waiting for the quorum of the data that is already inserted';

SYSTEM ENABLE FAILPOINT simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum;
INSERT INTO r1 VALUES (1, 'a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT simple_replicated_merge_tree_keeper_error_while_waiting_for_quorum;

SELECT 'The INSERT is repeated';

INSERT INTO r1 VALUES (1, 'a');
SELECT 'r1', count() FROM r1;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
