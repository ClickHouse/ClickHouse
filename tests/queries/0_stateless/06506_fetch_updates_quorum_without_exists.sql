-- Tags: replica, no-shared-merge-tree, no-replicated-database
-- Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
-- Tag no-replicated-database: explicit replicas share one ZooKeeper path.

DROP TABLE IF EXISTS t_r1 SYNC;
DROP TABLE IF EXISTS t_r2 SYNC;
DROP TABLE IF EXISTS old_r1 SYNC;
DROP TABLE IF EXISTS old_r2 SYNC;

CREATE TABLE t_r1 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
CREATE TABLE t_r2 (x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;

SET async_insert = 0, insert_keeper_fault_injection_probability = 0, insert_quorum = 2;

INSERT INTO t_r1 SETTINGS insert_quorum_parallel = 1 VALUES (1);
INSERT INTO t_r1 SETTINGS insert_quorum_parallel = 0 VALUES (2);

-- The fetching replica reads the quorum node without checking that it exists first.
SYSTEM FLUSH LOGS zookeeper_log;
SELECT count() FROM system.zookeeper_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND op_num = 'Exists'
    AND (path LIKE '%/' || currentDatabase() || '/t/quorum/parallel/%' OR path LIKE '%/' || currentDatabase() || '/t/quorum/status');

-- Tables with the deprecated syntax have only the sequential quorum.
SET allow_deprecated_syntax_for_merge_tree = 1;
CREATE TABLE old_r1 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/old', 'r1', d, x, 8192);
CREATE TABLE old_r2 (d Date, x UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/old', 'r2', d, x, 8192);
INSERT INTO old_r1 SETTINGS insert_quorum_parallel = 0 VALUES ('2020-01-01', 1);
SELECT count() FROM old_r2;

DROP TABLE t_r1 SYNC;
DROP TABLE t_r2 SYNC;
DROP TABLE old_r1 SYNC;
DROP TABLE old_r2 SYNC;
