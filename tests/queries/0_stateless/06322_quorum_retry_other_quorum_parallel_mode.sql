-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: three explicit replicas share one ZooKeeper path.
-- Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

-- A quorum insert deduplicated against a part written with the other insert_quorum_parallel
-- must wait for that part's quorum node, not report success while the quorum is pending.

DROP TABLE IF EXISTS t_r1;
DROP TABLE IF EXISTS t_r2;
DROP TABLE IF EXISTS t_r3;

CREATE TABLE t_r1 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY s;
CREATE TABLE t_r2 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY s;
CREATE TABLE t_r3 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY s;

SET insert_keeper_fault_injection_probability = 0;
SET deduplicate_insert = 'enable';
SET async_insert = 0;
SET insert_quorum = 2;
SET receive_timeout = 60;

-- Sequential original (/quorum/status), parallel retry.
SYSTEM STOP FETCHES t_r1;
SYSTEM STOP FETCHES t_r3;
INSERT INTO t_r2 SETTINGS insert_quorum_parallel = 0, insert_quorum_timeout = 0 VALUES ('a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
DETACH TABLE t_r2;
INSERT INTO t_r3 SETTINGS insert_quorum_parallel = 1, insert_quorum_timeout = 1000 VALUES ('a'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT count() FROM t_r3;
ATTACH TABLE t_r2;
SYSTEM START FETCHES t_r1;
SYSTEM START FETCHES t_r3;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r3;

-- Parallel original (/quorum/parallel/all_1_1_0), sequential retry.
SYSTEM STOP FETCHES t_r1;
SYSTEM STOP FETCHES t_r3;
INSERT INTO t_r2 SETTINGS insert_quorum_parallel = 1, insert_quorum_timeout = 0 VALUES ('b'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
DETACH TABLE t_r2;
INSERT INTO t_r3 SETTINGS insert_quorum_parallel = 0, insert_quorum_timeout = 1000 VALUES ('b'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT count() FROM t_r3;
ATTACH TABLE t_r2;
SYSTEM START FETCHES t_r1;
SYSTEM START FETCHES t_r3;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2;
SYSTEM SYNC REPLICA t_r3;

SELECT _table, s FROM merge(currentDatabase(), '^t_r[123]$') ORDER BY ALL;

DROP TABLE t_r1;
DROP TABLE t_r2;
DROP TABLE t_r3;
