-- Tags: replica, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: explicit replicas share one ZooKeeper path.

DROP TABLE IF EXISTS t_r1 SYNC;
DROP TABLE IF EXISTS t_r2 SYNC;
DROP TABLE IF EXISTS t_r3 SYNC;

CREATE TABLE t_r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
CREATE TABLE t_r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;
CREATE TABLE t_r3 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY x;

SET async_insert = 0, insert_keeper_fault_injection_probability = 0, insert_quorum_parallel = 1;

-- The first replica that fetches the part removes the quorum node, and the watch reports it.
INSERT INTO t_r1 SETTINGS insert_quorum = 2 VALUES (1);
SYSTEM FLUSH LOGS zookeeper_log, query_log;
SELECT count() FROM system.zookeeper_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND op_num = 'Get' AND path LIKE '%/quorum/parallel/%'
    AND query_id = (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_kind = 'Insert' AND type = 'QueryFinish');

-- A replica that adds itself to the quorum only changes the node, so the insert keeps waiting.
SYSTEM STOP FETCHES t_r3;
INSERT INTO t_r1 SETTINGS insert_quorum = 3, insert_quorum_timeout = 1000 VALUES (2); -- { serverError UNKNOWN_STATUS_OF_INSERT }
SYSTEM START FETCHES t_r3;

DROP TABLE t_r1 SYNC;
DROP TABLE t_r2 SYNC;
DROP TABLE t_r3 SYNC;
