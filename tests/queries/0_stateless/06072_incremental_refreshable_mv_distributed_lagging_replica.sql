-- Tags: no-parallel, zookeeper, atomic-database, shard, no-shared-merge-tree
-- Tag no-parallel: the databases `shard_0` and `shard_1` are fixed by the cluster.
-- Tag no-shared-merge-tree: the replicas are two tables in different databases sharing a ZooKeeper path, which `SharedMergeTree`
-- does not support: they become independent tables with different identities, so the cursor is rightly rejected.

-- An incremental refresh from a `Distributed` table can read a shard from another replica in the next refresh. A
-- replica that has not fetched a partition yet must not make the cursor forget the position in that partition,
-- otherwise the next refresh from an up-to-date replica reads the partition from the beginning, duplicating its rows.

DROP DATABASE IF EXISTS shard_0;
DROP DATABASE IF EXISTS shard_1;
CREATE DATABASE shard_0;
CREATE DATABASE shard_1;

CREATE TABLE shard_0.src (p UInt64, a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/' || currentDatabase() || '/06072_lagging_replica/src', 'a') PARTITION BY p ORDER BY a
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE shard_1.src (p UInt64, a UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/' || currentDatabase() || '/06072_lagging_replica/src', 'b') PARTITION BY p ORDER BY a
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

-- The second replica does not fetch the partition.
SYSTEM STOP REPLICATION QUEUES shard_1.src;
INSERT INTO shard_0.src VALUES (1, 1);

CREATE TABLE d (p UInt64, a UInt64) ENGINE = Distributed(test_cluster_two_replicas_different_databases, '', src);
CREATE TABLE tgt (p UInt64, a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE MATERIALIZED VIEW mv
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT p, a FROM d
    SETTINGS prefer_localhost_replica = 0, load_balancing = 'in_order', use_hedged_requests = 0,
        max_replica_delay_for_distributed_queries = 0;

SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT groupArraySorted(10)(a) FROM tgt;

-- The first replica is unavailable: the refresh reads the lagging replica, which has no partition.
DETACH TABLE shard_0.src;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT groupArraySorted(10)(a) FROM tgt;

-- Back to the first replica: the position in the partition is kept, so nothing is appended again.
ATTACH TABLE shard_0.src;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT groupArraySorted(10)(a) FROM tgt;

-- Only the new rows are appended.
INSERT INTO shard_0.src VALUES (1, 2), (2, 3);
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT groupArraySorted(10)(a) FROM tgt;

DROP TABLE mv;
DROP TABLE tgt;
DROP TABLE d;
DROP DATABASE shard_0 SYNC;
DROP DATABASE shard_1 SYNC;
