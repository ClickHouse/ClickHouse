-- Tags: zookeeper, no-parallel, no-shared-merge-tree, no-replicated-database, no-fasttest
-- The failpoint is server-global.

CREATE TABLE auto_quorum_drop_partition (p UInt8, id UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/auto_quorum_drop_partition', 'r1')
PARTITION BY p ORDER BY id;

SET async_insert = 0, insert_quorum = 'auto', insert_quorum_parallel = 0,
    insert_keeper_max_retries = 0, insert_keeper_fault_injection_probability = 0;
SYSTEM STOP MERGES auto_quorum_drop_partition;
INSERT INTO auto_quorum_drop_partition VALUES (2, 3);

SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
INSERT INTO auto_quorum_drop_partition VALUES (0, 1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;

SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_drop_partition/quorum' AND name = 'status';

-- Dropping a different partition must not clear the pending status for partition 0.
ALTER TABLE auto_quorum_drop_partition DROP PARTITION 2 SETTINGS alter_sync = 2;
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_drop_partition/quorum' AND name = 'status';

ALTER TABLE auto_quorum_drop_partition DROP PARTITION 0 SETTINGS alter_sync = 2;
INSERT INTO auto_quorum_drop_partition VALUES (1, 2);
SELECT p, id FROM auto_quorum_drop_partition ORDER BY p SETTINGS select_sequential_consistency = 0;
SELECT p, id FROM auto_quorum_drop_partition ORDER BY p SETTINGS select_sequential_consistency = 1;
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_drop_partition/quorum' AND name = 'status';

-- Cleanup also belongs to the replicated drop when the ALTER itself does not wait.
SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
INSERT INTO auto_quorum_drop_partition VALUES (1, 3); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
ALTER TABLE auto_quorum_drop_partition DROP PARTITION 1 SETTINGS alter_sync = 0;
SYSTEM SYNC REPLICA auto_quorum_drop_partition;
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_drop_partition/quorum' AND name = 'status';

INSERT INTO auto_quorum_drop_partition VALUES (1, 4);
SELECT p, id FROM auto_quorum_drop_partition ORDER BY p SETTINGS select_sequential_consistency = 1;

DROP TABLE auto_quorum_drop_partition SYNC;
