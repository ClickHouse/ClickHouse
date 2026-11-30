-- Tags: zookeeper, no-parallel, no-shared-merge-tree, no-replicated-database, no-fasttest
-- The server-global failpoint needs isolation and a build with fault injection enabled.

CREATE TABLE auto_quorum_mode_switch (id UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/auto_quorum_mode_switch', 'r1')
ORDER BY id;
SET async_insert = 0, insert_quorum = 'auto', insert_quorum_parallel = 0,
    insert_keeper_max_retries = 0, insert_keeper_fault_injection_probability = 0;
SYSTEM STOP MERGES auto_quorum_mode_switch;

-- Leave an already-satisfied shared quorum entry behind after committing the first part.
SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
INSERT INTO auto_quorum_mode_switch VALUES (1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_mode_switch/quorum' AND name = 'status';

-- Switch immediately: no sequential retry or restart has finalized the shared quorum.
SET insert_quorum_parallel = 1;
INSERT INTO auto_quorum_mode_switch VALUES (2);
SELECT count() FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/auto_quorum_mode_switch/quorum' AND name = 'status';

-- The sequential watermark guarantees the first row, not the later parallel insert.
SET insert_quorum_parallel = 0;
SELECT id FROM auto_quorum_mode_switch WHERE id = 1 SETTINGS select_sequential_consistency = 1;
SELECT id FROM auto_quorum_mode_switch ORDER BY id SETTINGS select_sequential_consistency = 0;
DROP TABLE auto_quorum_mode_switch SYNC;
