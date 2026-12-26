-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database: the ALTER runs in the DDL worker, and the initiator's wait for it handles 'break' on its own
-- no-shared-merge-tree: SharedMergeTree waits for mutations in its own code

-- A synchronous wait for a mutation stops at max_execution_time also with timeout_overflow_mode = 'break'.
-- The mutation stays queued, because merges are stopped.

DROP TABLE IF EXISTS t_mutation_wait;
CREATE TABLE t_mutation_wait (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mutation_wait VALUES (1, 0);
SYSTEM STOP MERGES t_mutation_wait;
ALTER TABLE t_mutation_wait UPDATE value = value + 1 WHERE 1
SETTINGS mutations_sync = 1, max_execution_time = 1, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }
SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutation_wait';
DROP TABLE t_mutation_wait;

DROP TABLE IF EXISTS t_mutation_wait_replicated;
CREATE TABLE t_mutation_wait_replicated (id UInt64, value UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_mutation_wait_replicated', 'r1') ORDER BY id;
INSERT INTO t_mutation_wait_replicated VALUES (1, 0);
SYSTEM STOP MERGES t_mutation_wait_replicated;
ALTER TABLE t_mutation_wait_replicated UPDATE value = value + 1 WHERE 1
SETTINGS mutations_sync = 2, max_execution_time = 1, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_mutation_wait_replicated/mutations';
DROP TABLE t_mutation_wait_replicated SYNC;
