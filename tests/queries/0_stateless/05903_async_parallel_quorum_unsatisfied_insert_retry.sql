-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test expects that a quorum of an insert is marked as failed, and reads the quorum nodes of `ReplicatedMergeTree` in Keeper
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: three explicit replicas share one ZooKeeper path.

DROP TABLE IF EXISTS t_r1;
DROP TABLE IF EXISTS t_r2;
DROP TABLE IF EXISTS t_r3;

CREATE TABLE t_r1 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY s;
CREATE TABLE t_r2 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY s;
CREATE TABLE t_r3 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY s;

SET insert_keeper_fault_injection_probability = 0;
SET deduplicate_insert = 'enable';
-- The flush that misses the quorum logs its error on the server.
SET send_logs_level = 'fatal';

SYSTEM STOP FETCHES t_r1;
SYSTEM STOP FETCHES t_r3;

-- Two async inserts squashed into one part, all_0_0_0, with two deduplication hashes.
INSERT INTO t_r2 SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 600000, insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 0 VALUES ('a');
INSERT INTO t_r2 SETTINGS async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 600000, insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 0 VALUES ('b');
SYSTEM FLUSH ASYNC INSERT QUEUE t_r2;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r2' AND active;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/deduplication_hashes';

-- No active replica has all_0_0_0, so r3 marks its quorum as failed and forgets both hashes.
DETACH TABLE t_r2;
SYSTEM START FETCHES t_r3;
SET receive_timeout = 60;
SYSTEM SYNC REPLICA t_r3 LIGHTWEIGHT FROM 'r2';
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/quorum/failed_parts';
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/deduplication_hashes';

-- Retrying the failed inserts writes them. Synchronous, so the async deduplication cache (#134260) plays no part.
INSERT INTO t_r3 SETTINGS async_insert = 0 VALUES ('a');
INSERT INTO t_r3 SETTINGS async_insert = 0 VALUES ('b');
SELECT * FROM t_r3 ORDER BY ALL;

-- r2 detaches its copy of the failed part, and every replica ends with each row once.
ATTACH TABLE t_r2;
SYSTEM START FETCHES t_r1;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2;
SYSTEM SYNC REPLICA t_r3;
SELECT reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_r2';
SELECT _table, s FROM merge(currentDatabase(), '^t_r[123]$') ORDER BY ALL;

DROP TABLE t_r1;
DROP TABLE t_r2;
DROP TABLE t_r3;
