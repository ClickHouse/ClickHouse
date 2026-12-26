-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: the test checks the requests of `ReplicatedMergeTree` to its replication log, and there is no replication log
-- no-shared-merge-tree: no replication log in ZooKeeper

DROP TABLE IF EXISTS t SYNC;
CREATE TABLE t (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;
SYSTEM SYNC REPLICA t;
SYSTEM FLUSH LOGS zookeeper_log, query_log;

SELECT countIf(op_num = 'Get'), countIf(op_num = 'List') > 0
FROM system.zookeeper_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request'
    AND path = (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't') || '/log'
    AND query_id = (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
            AND query LIKE 'SYSTEM SYNC REPLICA t%'
        ORDER BY event_time_microseconds DESC LIMIT 1);

DROP TABLE t SYNC;
