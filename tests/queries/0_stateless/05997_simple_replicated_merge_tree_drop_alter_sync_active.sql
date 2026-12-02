-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the test relies on the number of replicas of the table.

-- The queries that remove data wait for all replicas with `alter_sync = 2` and only for the active replicas with `alter_sync = 3`.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key % 4 ORDER BY key;
CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY key % 4 ORDER BY key;

INSERT INTO r1 SELECT number FROM numbers(100);
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;

-- The replica remains in Keeper, but it is not active.
DETACH TABLE r2 SYNC;

SET replication_wait_for_inactive_replica_timeout = 1;

ALTER TABLE r1 DROP PARTITION 0 SETTINGS alter_sync = 2; -- { serverError UNFINISHED }
SELECT 'r1 after DROP PARTITION that waits for all replicas', count() FROM r1;

ALTER TABLE r1 DROP PARTITION 1 SETTINGS alter_sync = 3;
SELECT 'r1 after DROP PARTITION', count() FROM r1;

ALTER TABLE r1 DETACH PARTITION 2 SETTINGS alter_sync = 3;
SELECT 'r1 after DETACH PARTITION', count() FROM r1;

TRUNCATE TABLE r1 SETTINGS alter_sync = 3;
SELECT 'r1 after TRUNCATE', count() FROM r1;

ATTACH TABLE r2;
SYSTEM SYNC REPLICA r2;
SELECT 'r2', count() FROM r2;

DROP TABLE r1 SYNC;
DROP TABLE r2 SYNC;
