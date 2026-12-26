-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
CREATE TABLE r2 (key UInt64, value String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

SELECT 'The parts that a replica has to obtain are shown in place of the replication queue';
SYSTEM STOP FETCHES r2;
INSERT INTO r1 VALUES (1, 'a'), (2, 'a');

-- It does not wait for the parts.
SYSTEM SYNC REPLICA r2 PULL;

SELECT table, is_leader, is_readonly, isNull(readonly_start_time), queue_size, inserts_in_queue, merges_in_queue, part_mutations_in_queue,
    total_replicas, active_replicas, replica_name, replica_path = zookeeper_path || '/replicas/' || replica_name
FROM system.replicas WHERE database = currentDatabase() ORDER BY table;

SELECT 'r2', count() FROM r2;

SELECT 'A mutation is not done on a replica that does not have the rows';
ALTER TABLE r1 UPDATE value = 'b' WHERE 1 SETTINGS mutations_sync = 1;
SYSTEM SYNC REPLICA r2 PULL;
SELECT table, is_done FROM system.mutations WHERE database = currentDatabase() ORDER BY table;

SELECT 'With the FROM modifier, only the data of the specified replicas is waited for';
SYSTEM SYNC REPLICA r2 LIGHTWEIGHT FROM 'r3'; -- { serverError BAD_ARGUMENTS }
SYSTEM SYNC REPLICA r2 LIGHTWEIGHT FROM 'r2';
SELECT 'r2', count() FROM r2;

SYSTEM START FETCHES r2;
SYSTEM SYNC REPLICA r2 LIGHTWEIGHT FROM 'r1';
SELECT 'r2', count(), countIf(value = 'b') FROM r2;

SYSTEM SYNC REPLICA r2;
SYSTEM SYNC REPLICA r2 PULL;
SELECT table, is_done FROM system.mutations WHERE database = currentDatabase() ORDER BY table;
SELECT table, queue_size, absolute_delay FROM system.replicas WHERE database = currentDatabase() ORDER BY table;

SELECT 'CHECK TABLE';
CHECK TABLE r1 SETTINGS check_query_single_value_result = 1;
CHECK TABLE r2 SETTINGS check_query_single_value_result = 1;
CHECK TABLE r2 PARTITION tuple() SETTINGS check_query_single_value_result = 1;
CHECK TABLE r2 PART 'all_100_100_0'; -- { serverError NO_SUCH_DATA_PART }

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
