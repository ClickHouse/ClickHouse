-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
-- no-shared-merge-tree: the test is about `ReplicatedMergeTree` and another table engine.
-- no-replicated-database: the test creates the replicas of one table in one database.
-- no-simple-replicated-merge-tree: the test needs both `ReplicatedMergeTree` and `SimpleReplicatedMergeTree`.

-- A replica of `ReplicatedMergeTree` cannot be added to a table of `SimpleReplicatedMergeTree` and vice versa:
-- the nodes of the tables in Keeper are incompatible, and such a replica would never work.

SET enable_simple_replicated_merge_tree = 1;

DROP TABLE IF EXISTS simple_r1 SYNC;
DROP TABLE IF EXISTS simple_r2 SYNC;
DROP TABLE IF EXISTS rmt_r1 SYNC;
DROP TABLE IF EXISTS rmt_r2 SYNC;

CREATE TABLE simple_r1 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/simple', 'r1') ORDER BY k;
INSERT INTO simple_r1 VALUES (1);

CREATE TABLE rmt_r2 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/simple', 'r2') ORDER BY k; -- { serverError METADATA_MISMATCH }

-- The rejected replica is not registered: a query that waits for all replicas does not wait for it.
ALTER TABLE simple_r1 DROP PARTITION tuple() SETTINGS alter_sync = 2, replication_wait_for_inactive_replica_timeout = 1;
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/simple/replicas' ORDER BY name;

CREATE TABLE rmt_r1 (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rmt', 'r1') ORDER BY k;
INSERT INTO rmt_r1 VALUES (1);

CREATE TABLE simple_r2 (k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/rmt', 'r2') ORDER BY k; -- { serverError METADATA_MISMATCH }

SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/rmt/replicas' ORDER BY name;
SELECT * FROM rmt_r1;

DROP TABLE simple_r1 SYNC;
DROP TABLE rmt_r1 SYNC;
