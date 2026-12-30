-- Tags: no-parallel, shard
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time.

-- A non-parallel quorum insert completes the local writing jobs of a `Distributed` table one after
-- another. A `Buffer` target may hide a `ReplicatedMergeTree`, so it takes that path without Keeper.
-- The thread waiting for a local job must park its CPU slot: in a workload with one slot the job
-- would otherwise wait for the slot until the query is cancelled.

DROP TABLE IF EXISTS t_06525_dist;
DROP TABLE IF EXISTS t_06525_buf;
DROP TABLE IF EXISTS t_06525_dst;
DROP TABLE IF EXISTS t_06525_dist2;
DROP TABLE IF EXISTS t_06525_buf2;
DROP TABLE IF EXISTS t_06525_dst2;
DROP TABLE IF EXISTS t_06525_src_dist;
DROP TABLE IF EXISTS t_06525_src;
DROP WORKLOAD IF EXISTS 06525_wl;
DROP WORKLOAD IF EXISTS 06525_all;
DROP RESOURCE IF EXISTS 06525_cpu;
CREATE RESOURCE 06525_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 06525_all;
CREATE WORKLOAD 06525_wl IN 06525_all SETTINGS max_concurrent_threads = 1;

CREATE TABLE t_06525_dst (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_06525_buf (x UInt64, y UInt64 DEFAULT cityHash64(arrayMap(i -> cityHash64(x, i), range(500))))
    ENGINE = Buffer(currentDatabase(), t_06525_dst, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE t_06525_dist (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_06525_buf, x);

CREATE TABLE t_06525_dst2 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_06525_buf2 (x UInt64)
    ENGINE = Buffer(currentDatabase(), t_06525_dst2, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE t_06525_dist2 (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_06525_buf2, x);

CREATE TABLE t_06525_src (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_06525_src SELECT number FROM numbers(5000);
CREATE TABLE t_06525_src_dist (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_06525_src, x);

-- The local jobs of `DistributedSink`
INSERT INTO t_06525_dist SELECT number FROM numbers(10000)
SETTINGS workload = '06525_wl', use_concurrency_control = 1, max_threads = 1, max_insert_threads = 1, async_insert = 0,
    distributed_foreground_insert = 1, prefer_localhost_replica = 1, insert_quorum = 2, insert_quorum_parallel = 0,
    max_execution_time = 60, max_block_size = 10000, min_insert_block_size_rows = 10000, min_insert_block_size_bytes = 0;

-- The nested local `INSERT`s of `parallel_distributed_insert_select`
INSERT INTO t_06525_dist2 SELECT x FROM t_06525_src_dist
SETTINGS workload = '06525_wl', use_concurrency_control = 1, max_threads = 1, max_insert_threads = 1, async_insert = 0,
    parallel_distributed_insert_select = 2, prefer_localhost_replica = 1, insert_quorum = 2, insert_quorum_parallel = 0,
    insert_deduplicate = 0, max_execution_time = 60;

SELECT count() FROM t_06525_buf;
SELECT count() FROM t_06525_buf2;

DROP TABLE t_06525_dist;
DROP TABLE t_06525_buf;
DROP TABLE t_06525_dst;
DROP TABLE t_06525_dist2;
DROP TABLE t_06525_buf2;
DROP TABLE t_06525_dst2;
DROP TABLE t_06525_src_dist;
DROP TABLE t_06525_src;
DROP WORKLOAD 06525_wl;
DROP WORKLOAD 06525_all;
DROP RESOURCE 06525_cpu;
