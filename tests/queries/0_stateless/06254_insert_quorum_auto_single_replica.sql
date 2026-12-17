-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database: the tables must have only the replicas created here.
-- no-shared-merge-tree: SharedMergeTree has no insert quorum.

DROP TABLE IF EXISTS t_quorum_auto SYNC;
DROP TABLE IF EXISTS t_quorum_auto_shrink_r1 SYNC;
DROP TABLE IF EXISTS t_quorum_auto_shrink_r2 SYNC;

SET insert_keeper_fault_injection_probability = 0;
SET insert_quorum = 'auto', insert_quorum_timeout = 3000;

-- One registered replica: its own write reaches the majority quorum, so the inserts do not wait.
CREATE TABLE t_quorum_auto (k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_quorum_auto', 'r1')
PARTITION BY k ORDER BY k;

INSERT INTO t_quorum_auto SETTINGS async_insert = 1, wait_for_async_insert = 1, insert_quorum_parallel = 1 VALUES (7);
SET async_insert = 0;
INSERT INTO t_quorum_auto SETTINGS insert_quorum_parallel = 1 VALUES (1), (2), (3);
INSERT INTO t_quorum_auto SETTINGS insert_quorum_parallel = 0 VALUES (4), (5);
-- The reached quorum is not waited for, so even a zero timeout succeeds.
INSERT INTO t_quorum_auto SETTINGS insert_quorum_parallel = 1, insert_quorum_timeout = 0 VALUES (6);
-- A retry is deduplicated and does not wait either.
INSERT INTO t_quorum_auto SETTINGS insert_quorum_parallel = 1 VALUES (1), (2), (3);

SELECT k FROM t_quorum_auto ORDER BY k;
SELECT k FROM t_quorum_auto ORDER BY k SETTINGS select_sequential_consistency = 1;
-- No quorum entry is left behind.
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto/quorum/parallel';
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t_quorum_auto/quorum' AND name = 'status';

-- Two registered replicas: the majority is 2.
CREATE TABLE t_quorum_auto_shrink_r1 (k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_quorum_auto_shrink', 'r1') ORDER BY k;
CREATE TABLE t_quorum_auto_shrink_r2 (k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_quorum_auto_shrink', 'r2') ORDER BY k;
SYSTEM STOP MERGES t_quorum_auto_shrink_r1;

INSERT INTO t_quorum_auto_shrink_r1 SETTINGS insert_quorum_parallel = 0, insert_quorum_timeout = 60000 VALUES (1);

-- One of the two registered replicas is inactive: the insert fails before writing.
DETACH TABLE t_quorum_auto_shrink_r2;
INSERT INTO t_quorum_auto_shrink_r1 SETTINGS insert_quorum_parallel = 1 VALUES (2); -- { serverError TOO_FEW_LIVE_REPLICAS }
INSERT INTO t_quorum_auto_shrink_r1 SETTINGS insert_quorum_parallel = 0 VALUES (2); -- { serverError TOO_FEW_LIVE_REPLICAS }
ATTACH TABLE t_quorum_auto_shrink_r2;

-- After the second replica is dropped, a quorum insert still advances the quorum watermark,
-- so a sequentially consistent read sees it.
DROP TABLE t_quorum_auto_shrink_r2 SYNC;
INSERT INTO t_quorum_auto_shrink_r1 SETTINGS insert_quorum_parallel = 0 VALUES (2);
SELECT k FROM t_quorum_auto_shrink_r1 ORDER BY k SETTINGS select_sequential_consistency = 1;

DROP TABLE t_quorum_auto SYNC;
DROP TABLE t_quorum_auto_shrink_r1 SYNC;
