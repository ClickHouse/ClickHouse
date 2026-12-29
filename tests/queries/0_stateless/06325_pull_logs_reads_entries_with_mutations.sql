-- Tags: replica, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: no replication log in ZooKeeper.
-- Tag no-replicated-database: explicit replicas share one ZooKeeper path.

DROP TABLE IF EXISTS t_r1 SYNC;
DROP TABLE IF EXISTS t_r2 SYNC;

CREATE TABLE t_r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
CREATE TABLE t_r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;

INSERT INTO t_r1 VALUES (1);
SYSTEM SYNC REPLICA t_r2;
SYSTEM FLUSH LOGS zookeeper_log;

-- The pull of r2 that copied the entry to its queue reads the entry before it lists the mutations.
WITH
    (SELECT zookeeper_path FROM system.replicas WHERE database = currentDatabase() AND table = 't_r2') AS zk,
    (
        SELECT (thread_id, xid) FROM system.zookeeper_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND path LIKE zk || '/replicas/r2/queue/queue-%'
        ORDER BY xid LIMIT 1
    ) AS commit,
    (
        SELECT max(xid) FROM system.zookeeper_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND thread_id = commit.1 AND xid < commit.2
            AND path = zk || '/replicas/r2/log_pointer'
    ) AS pull_start
SELECT argMin(if(path LIKE '%/mutations', 'mutations', 'entry'), xid)
FROM system.zookeeper_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND thread_id = commit.1 AND xid > pull_start AND xid < commit.2
    AND (path = zk || '/mutations' OR path LIKE zk || '/log/log-%');

DROP TABLE t_r1 SYNC;
DROP TABLE t_r2 SYNC;
