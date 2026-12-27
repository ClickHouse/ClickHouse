-- Tags: no-parallel, shard
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time.

DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_local;
DROP TABLE IF EXISTS t_heavy;
DROP TABLE IF EXISTS mv_big_1;
DROP TABLE IF EXISTS mv_big_2;
DROP TABLE IF EXISTS mv_big_3;
DROP TABLE IF EXISTS t_big_hash;
DROP TABLE IF EXISTS t_big;
DROP WORKLOAD IF EXISTS 05406_wl;
DROP WORKLOAD IF EXISTS 05406_all;
DROP RESOURCE IF EXISTS 05406_cpu;
CREATE RESOURCE 05406_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 05406_all;
CREATE WORKLOAD 05406_wl IN 05406_all SETTINGS max_concurrent_threads = 1;

CREATE TABLE t_local (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_heavy (x UInt64, y UInt64 MATERIALIZED cityHash64(arrayMap(i -> cityHash64(x, i), range(10)))) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_dist AS t_local ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_local, x);

-- The views make one block cost the shard several CPU quanta
CREATE TABLE t_big (x UInt64, s String) ENGINE = Null;
CREATE TABLE t_big_hash (h UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_big_1 TO t_big_hash AS SELECT cityHash64(arrayMap(i -> cityHash64(x, i, 1), range(1500))) AS h FROM t_big;
CREATE MATERIALIZED VIEW mv_big_2 TO t_big_hash AS SELECT cityHash64(arrayMap(i -> cityHash64(x, i, 2), range(1500))) AS h FROM t_big;
CREATE MATERIALIZED VIEW mv_big_3 TO t_big_hash AS SELECT cityHash64(arrayMap(i -> cityHash64(x, i, 3), range(1500))) AS h FROM t_big;

-- Each query runs in a workload with one CPU slot. A thread that waits for another thread of the query (the shard,
-- a writing job, the next packet) must give the slot back.

-- The writing job sends one large block and waits for the remote shard to finish the insert
INSERT INTO FUNCTION remote('127.0.0.2', currentDatabase(), t_heavy) SELECT number FROM numbers(1000000)
SETTINGS workload = '05406_wl', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1, async_insert = 0,
    max_block_size = 65409, max_execution_time = 60, prefer_localhost_replica = 0,
    min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0, log_queries = 1, log_comment = '05406_q1';

-- The initiator waits for the local writing job, which is idle between the blocks
INSERT INTO FUNCTION remote('127.0.0.1', currentDatabase(), t_local)
SELECT cityHash64(arrayMap(i -> cityHash64(number, i), range(20))) FROM numbers(600000)
SETTINGS workload = '05406_wl', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1, async_insert = 0,
    max_block_size = 65409, max_execution_time = 60, prefer_localhost_replica = 1,
    min_insert_block_size_rows = 262144, min_insert_block_size_bytes = 0, log_queries = 1, log_comment = '05406_q2';

-- The initiator waits for a local and a remote writing job
INSERT INTO t_dist SELECT cityHash64(arrayMap(i -> cityHash64(number, i), range(20))) FROM numbers(450000)
SETTINGS workload = '05406_wl', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1, async_insert = 0,
    max_block_size = 65409, max_execution_time = 60, prefer_localhost_replica = 1, distributed_foreground_insert = 1,
    log_queries = 1, log_comment = '05406_q3';

-- The writing job waits until the shard reads the next block from the full socket
-- No async executor for the views: with one slot it also hangs for an insert into a local table
INSERT INTO FUNCTION remote('127.0.0.2', currentDatabase(), t_big) SELECT number, randomString(4000) FROM numbers(20000)
SETTINGS workload = '05406_wl', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1, async_insert = 0,
    max_block_size = 2000, max_execution_time = 60, prefer_localhost_replica = 0,
    min_insert_block_size_rows = 2000, min_insert_block_size_bytes = 0, use_async_executor_for_materialized_views = 0,
    log_queries = 1, log_comment = '05406_q4';

SELECT count() FROM t_heavy;
SELECT count() FROM t_local;

-- Finishing a random-shard insert can require both shards even though each block uses only one.
CREATE TABLE t_random AS t_local ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_local);
INSERT INTO t_random SELECT number FROM numbers(1000000)
SETTINGS workload = '05406_wl', max_threads = 1, max_insert_threads = 1, use_concurrency_control = 1,
    async_insert = 0, distributed_foreground_insert = 1, insert_distributed_one_random_shard = 1,
    prefer_localhost_replica = 1, max_execution_time = 60, max_block_size = 16384,
    min_insert_block_size_rows = 16384, min_insert_block_size_bytes = 0;
SELECT count() FROM t_local;
DROP TABLE t_random;

SYSTEM FLUSH LOGS query_log;

-- The waiting threads parked their CPU slots
SELECT log_comment, ProfileEvents['ConcurrencyControlParks'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment LIKE '05406_q%'
    AND type = 'QueryFinish' AND is_initial_query
ORDER BY log_comment;

DROP TABLE t_dist;
DROP TABLE t_local;
DROP TABLE t_heavy;
DROP TABLE mv_big_1;
DROP TABLE mv_big_2;
DROP TABLE mv_big_3;
DROP TABLE t_big_hash;
DROP TABLE t_big;
DROP WORKLOAD 05406_wl;
DROP WORKLOAD 05406_all;
DROP RESOURCE 05406_cpu;
