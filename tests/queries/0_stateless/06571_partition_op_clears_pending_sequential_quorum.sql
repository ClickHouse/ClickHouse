-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: two explicit replicas share one ZooKeeper path.
-- Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

DROP TABLE IF EXISTS t_r1;
DROP TABLE IF EXISTS t_r2;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;

CREATE TABLE t_r1 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY part_key ORDER BY id;
CREATE TABLE t_r2 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY part_key ORDER BY id;
CREATE TABLE dst (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1') PARTITION BY part_key ORDER BY id;
CREATE TABLE src (part_key Int64, id Int64) ENGINE = MergeTree PARTITION BY part_key ORDER BY id;
INSERT INTO src VALUES (3, 30), (7, 70);

SET insert_keeper_fault_injection_probability = 0;
SET insert_quorum = 2, insert_quorum_parallel = 0, select_sequential_consistency = 1;

SELECT 'DROP PARTITION';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (1, 1); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 DROP PARTITION 1;
SYSTEM SYNC REPLICA t_r1;
-- r2 must know the drop before it can fetch, otherwise the fetch itself may find that the part is lost.
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (1, 100);
SELECT 'r1', * FROM t_r1 WHERE part_key = 1 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 1 ORDER BY ALL;

SELECT 'DETACH PARTITION';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (2, 2); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 DETACH PARTITION 2;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (2, 200);
SELECT 'r1', * FROM t_r1 WHERE part_key = 2 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 2 ORDER BY ALL;

SELECT 'REPLACE PARTITION';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (3, 3); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 REPLACE PARTITION 3 FROM src;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (3, 300);
SELECT 'r1', * FROM t_r1 WHERE part_key = 3 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 3 ORDER BY ALL;

SELECT 'MOVE PARTITION TO TABLE';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (4, 4); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 MOVE PARTITION 4 TO TABLE dst;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (4, 400);
SELECT 'r1', * FROM t_r1 WHERE part_key = 4 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 4 ORDER BY ALL;
SELECT 'dst', * FROM dst ORDER BY ALL;

SELECT 'The replica with the part executes the drop last';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (5, 5); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM STOP REPLICATION QUEUES t_r1;
ALTER TABLE t_r1 DROP PARTITION 5 SETTINGS alter_sync = 0;
SYSTEM SYNC REPLICA t_r2;
-- r1 still has the part, so its quorum must stay pending.
SELECT 'r1 before', count() FROM t_r1 WHERE part_key = 5;
SYSTEM START REPLICATION QUEUES t_r1;
SYSTEM SYNC REPLICA t_r1;
SYSTEM START FETCHES t_r2;
INSERT INTO t_r1 VALUES (5, 500);
SELECT 'r1', * FROM t_r1 WHERE part_key = 5 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 5 ORDER BY ALL;

SELECT 'A drop of another partition does not fail the quorum';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (6, 6); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 DROP PARTITION 1;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
SELECT 'r1', * FROM t_r1 WHERE part_key = 6 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 6 ORDER BY ALL;

SELECT 'ATTACH PARTITION FROM drops nothing';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (7, 7); -- { serverError UNKNOWN_STATUS_OF_INSERT }
ALTER TABLE t_r1 ATTACH PARTITION 7 FROM src;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (7, 700);
SELECT 'r1', * FROM t_r1 WHERE part_key = 7 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 WHERE part_key = 7 ORDER BY ALL;

SELECT 'TRUNCATE';
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0 VALUES (8, 8); -- { serverError UNKNOWN_STATUS_OF_INSERT }
TRUNCATE TABLE t_r1;
SYSTEM SYNC REPLICA t_r1;
SYSTEM SYNC REPLICA t_r2 PULL;
SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
INSERT INTO t_r1 VALUES (8, 800);
SELECT 'r1', * FROM t_r1 ORDER BY ALL;
SELECT 'r2', * FROM t_r2 ORDER BY ALL;

SELECT 'failed_parts';
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/quorum/failed_parts' ORDER BY name;

DROP TABLE t_r1;
DROP TABLE t_r2;
DROP TABLE dst;
DROP TABLE src;
