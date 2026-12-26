-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: `MOVE PARTITION TO TABLE` is not supported
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: two explicit replicas share one ZooKeeper path.
-- Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

DROP TABLE IF EXISTS t_r1;
DROP TABLE IF EXISTS t_r2;
DROP TABLE IF EXISTS dst;

CREATE TABLE t_r1 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY part_key ORDER BY id;
CREATE TABLE t_r2 (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY part_key ORDER BY id;
CREATE TABLE dst (part_key Int64, id Int64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1') PARTITION BY part_key ORDER BY id;

SET insert_keeper_fault_injection_probability = 0;

INSERT INTO t_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (1, 1);
INSERT INTO t_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (2, 2);
INSERT INTO t_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (3, 3);
INSERT INTO t_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (4, 4);
INSERT INTO t_r1 SETTINGS insert_quorum = 2, insert_quorum_parallel = 0 VALUES (5, 5);

-- The waits fail because r2 is inactive, but the partitions are dropped.
DETACH TABLE t_r2;

ALTER TABLE t_r1 DROP PARTITION 1 SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 0; -- { serverError UNFINISHED }
SELECT * FROM t_r1 ORDER BY ALL SETTINGS select_sequential_consistency = 1;

ALTER TABLE t_r1 DETACH PARTITION 2 SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 0; -- { serverError UNFINISHED }
SELECT * FROM t_r1 ORDER BY ALL SETTINGS select_sequential_consistency = 1;

ALTER TABLE t_r1 MOVE PARTITION 3 TO TABLE dst SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 0; -- { serverError UNFINISHED }
SELECT * FROM t_r1 ORDER BY ALL SETTINGS select_sequential_consistency = 1;

-- TRUNCATE commits one entry per partition, and the first wait fails.
TRUNCATE TABLE t_r1 SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 0; -- { serverError UNFINISHED }
INSERT INTO t_r1 VALUES (6, 6);
SELECT * FROM t_r1 ORDER BY ALL SETTINGS select_sequential_consistency = 1;

ATTACH TABLE t_r2;
SYSTEM SYNC REPLICA t_r2;
SELECT * FROM t_r2 ORDER BY ALL SETTINGS select_sequential_consistency = 1;
SELECT * FROM dst ORDER BY ALL;

DROP TABLE t_r1;
DROP TABLE t_r2;
DROP TABLE dst;
