-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- The test needs two explicit replicas with independent replication queues.

DROP TABLE IF EXISTS rmt_local_r1 SYNC;
DROP TABLE IF EXISTS rmt_local_r2 SYNC;

-- number_of_free_entries_in_pool_to_execute_mutation = 0: a busy shared pool must not
-- replace the reason with a reason for all parts.
CREATE TABLE rmt_local_r1 (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_local', 'r1') ORDER BY id
SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0;
CREATE TABLE rmt_local_r2 AS rmt_local_r1
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt_local', 'r2') ORDER BY id
SETTINGS number_of_free_entries_in_pool_to_execute_mutation = 0;

-- Keep the same `GET_PART` queued on both replicas. Only the inserting replica already has the part.
SYSTEM STOP REPLICATION QUEUES rmt_local_r1;
SYSTEM STOP REPLICATION QUEUES rmt_local_r2;
SET insert_keeper_fault_injection_probability = 0;
INSERT INTO rmt_local_r1 VALUES (1, 1);
ALTER TABLE rmt_local_r1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
SYSTEM SYNC REPLICA rmt_local_r1 PULL;
SYSTEM SYNC REPLICA rmt_local_r2 PULL;

SELECT table, new_part_name FROM system.replication_queue
WHERE database = currentDatabase() AND table IN ('rmt_local_r1', 'rmt_local_r2') AND type = 'GET_PART'
ORDER BY table;

SELECT table, name FROM system.parts
WHERE database = currentDatabase() AND table IN ('rmt_local_r1', 'rmt_local_r2') AND active;

SELECT table, parts_to_do_names,
    arrayExists(reason -> startsWith(reason, 'Part is not created yet'), mapValues(parts_postpone_reasons))
FROM system.mutations
WHERE database = currentDatabase() AND table IN ('rmt_local_r1', 'rmt_local_r2')
ORDER BY table;

SYSTEM START REPLICATION QUEUES rmt_local_r1;
SYSTEM START REPLICATION QUEUES rmt_local_r2;
DROP TABLE rmt_local_r2 SYNC;
DROP TABLE rmt_local_r1 SYNC;
