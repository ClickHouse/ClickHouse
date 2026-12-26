-- Tags: replica, no-shared-merge-tree, no-replicated-database, no-async-insert
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: two explicit replicas share one ZooKeeper path.
-- Tag no-async-insert: a sequential quorum insert cannot be asynchronous.

DROP TABLE IF EXISTS t_r1;
DROP TABLE IF EXISTS t_r2;

CREATE TABLE t_r1 (p UInt8, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY s;
CREATE TABLE t_r2 (p UInt8, s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY s;

SET insert_keeper_fault_injection_probability = 0;
SET insert_quorum = 2;
SET insert_quorum_parallel = 1;

INSERT INTO t_r1 VALUES (1, 'a'), (2, 'b'), (3, 'c');
SELECT count() FROM t_r2;

-- A parallel quorum insert commits the parts of its partitions before it waits for their quorums.
SYSTEM STOP FETCHES t_r2;
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0, max_insert_delayed_streams_for_parallel_write = 0 VALUES (4, 'd'), (5, 'e'), (6, 'f'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r1' AND active AND partition IN ('4', '5', '6');
INSERT INTO t_r1 SETTINGS insert_quorum_timeout = 0, max_insert_delayed_streams_for_parallel_write = 1000 VALUES (7, 'g'), (8, 'h'), (9, 'i'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r1' AND active AND partition IN ('7', '8', '9');

-- A sequential quorum insert waits for each part before it commits the next one.
INSERT INTO t_r1 SETTINGS insert_quorum_parallel = 0, insert_quorum_timeout = 0, max_insert_delayed_streams_for_parallel_write = 0 VALUES (10, 'j'), (11, 'k'), (12, 'l'); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_r1' AND active AND partition IN ('10', '11', '12');

SYSTEM START FETCHES t_r2;
SYSTEM SYNC REPLICA t_r2;
SELECT * FROM t_r2 ORDER BY p;

DROP TABLE t_r1;
DROP TABLE t_r2;
