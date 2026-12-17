-- Tags: zookeeper, no-parallel, no-shared-merge-tree, no-replicated-database, no-fasttest
-- no-parallel: enables a server-global failpoint (replicated_merge_tree_insert_quorum_fail_0)
-- no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- no-replicated-database: the table must have exactly one replica.

DROP TABLE IF EXISTS t_quorum_auto_restart SYNC;
DROP TABLE IF EXISTS t_quorum_auto_restart_old SYNC;
CREATE TABLE t_quorum_auto_restart (k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_quorum_auto_restart', 'r1') ORDER BY k;

SET insert_keeper_fault_injection_probability = 0, insert_keeper_max_retries = 0, async_insert = 0;
SET insert_quorum = 'auto', insert_quorum_timeout = 3000;

-- The failpoint fails the quorum wait after the commit, so the reached quorum entry is left behind, in both modes.
SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
INSERT INTO t_quorum_auto_restart SETTINGS insert_quorum_parallel = 0 VALUES (1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM ENABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
INSERT INTO t_quorum_auto_restart SETTINGS insert_quorum_parallel = 1 VALUES (2); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM DISABLE FAILPOINT replicated_merge_tree_insert_quorum_fail_0;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto_restart/quorum' AND name = 'status';
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto_restart/quorum/parallel';

-- The replica has the parts, so its restart removes both entries.
SYSTEM RESTART REPLICA t_quorum_auto_restart;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto_restart/quorum' AND name = 'status';
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto_restart/quorum/parallel';
INSERT INTO t_quorum_auto_restart SETTINGS insert_quorum_parallel = 0 VALUES (3);
SELECT k FROM t_quorum_auto_restart ORDER BY k SETTINGS select_sequential_consistency = 1;

-- The deprecated syntax has no parallel quorum: its entry stays as before, and the restart still activates the table.
SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE t_quorum_auto_restart_old (d Date, k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_quorum_auto_restart_old', 'r1', d, k, 8192);
INSERT INTO t_quorum_auto_restart_old SETTINGS insert_quorum_parallel = 1, insert_quorum_timeout = 0 VALUES ('2020-01-01', 1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM RESTART REPLICA t_quorum_auto_restart_old;
SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_quorum_auto_restart_old';
INSERT INTO t_quorum_auto_restart_old SETTINGS insert_quorum_parallel = 0 VALUES ('2020-01-02', 2);
SELECT k FROM t_quorum_auto_restart_old ORDER BY k SETTINGS select_sequential_consistency = 1;

DROP TABLE t_quorum_auto_restart SYNC;
DROP TABLE t_quorum_auto_restart_old SYNC;
