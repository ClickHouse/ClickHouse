-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-async-insert
-- Tag no-replicated-database: Fails due to additional replicas or shards
-- Tag no-shared-merge-tree: No quorum
-- Tag no-async-insert: async inserts are not supported with non-parallel quorum inserts

-- `parallel_distributed_insert_select` rewrites an `INSERT ... SELECT` between two `Distributed`
-- tables into one nested `INSERT` per destination shard. This server is local for both shards of
-- `test_cluster_two_shards_localhost`, so two nested INSERTs write into the same `ReplicatedMergeTree`
-- table. For a non-parallel quorum insert they must run one after another: two in-flight quorum parts
-- of one table conflict on its quorum status node, and the second nested INSERT could fail with
-- `UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE` after the first one has already committed a part.

DROP TABLE IF EXISTS t_06037_src_dist;
DROP TABLE IF EXISTS t_06037_src;
DROP TABLE IF EXISTS t_06037_dst_dist;
DROP TABLE IF EXISTS t_06037_dst_r2;
DROP TABLE IF EXISTS t_06037_dst_r1;

CREATE TABLE t_06037_src (n UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_06037_src VALUES (0), (1);
CREATE TABLE t_06037_src_dist (n UInt64)
    ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_06037_src, n);

CREATE TABLE t_06037_dst_r1 (n UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_06037/dst', 'r1') ORDER BY n;
CREATE TABLE t_06037_dst_r2 (n UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_06037/dst', 'r2') ORDER BY n;
CREATE TABLE t_06037_dst_dist (n UInt64)
    ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_06037_dst_r1, n);

-- Both local shards read the same two rows of `t_06037_src`, so every query writes four rows.
-- Deduplication is disabled, otherwise the identical blocks of the two shards would be deduplicated.
INSERT INTO t_06037_dst_dist SELECT n FROM t_06037_src_dist
    SETTINGS parallel_distributed_insert_select = 1, distributed_foreground_insert = 1, prefer_localhost_replica = 1,
        insert_quorum = 2, insert_quorum_parallel = 0, insert_deduplicate = 0, max_distributed_connections = 2;

SELECT count(), sum(n) FROM t_06037_dst_r1 SETTINGS select_sequential_consistency = 1;

INSERT INTO t_06037_dst_dist SELECT n FROM t_06037_src_dist
    SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 1,
        insert_quorum = 2, insert_quorum_parallel = 0, insert_deduplicate = 0, max_distributed_connections = 2;

SELECT count(), sum(n) FROM t_06037_dst_r1 SETTINGS select_sequential_consistency = 1;

DROP TABLE t_06037_dst_dist;
DROP TABLE t_06037_dst_r2;
DROP TABLE t_06037_dst_r1;
DROP TABLE t_06037_src_dist;
DROP TABLE t_06037_src;
