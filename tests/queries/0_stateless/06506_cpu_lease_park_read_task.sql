-- Tags: no-parallel
-- no-parallel: the server allows only one MASTER THREAD / WORKER THREAD resource at a time.

-- A secondary query asks its initiator for the next read task. Here both run on this server in a workload with few slots,
-- and the initiator uses CPU itself. So all threads of the secondary query that wait for the answer must give their slots
-- back: the one that reads it from the socket, and the others that wait for this one on a mutex.

DROP WORKLOAD IF EXISTS 06506_read_task_wl;
DROP RESOURCE IF EXISTS 06506_read_task_cpu;
CREATE RESOURCE 06506_read_task_cpu (MASTER THREAD, WORKER THREAD);
CREATE WORKLOAD 06506_read_task_wl SETTINGS max_concurrent_threads = 3;

-- Reading in order uses at most one thread per part, hence many parts.
DROP TABLE IF EXISTS t;
CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k PARTITION BY k % 32 SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t SELECT number FROM numbers(204800);

SET workload = '06506_read_task_wl', use_concurrency_control = 1, max_threads = 8, max_execution_time = 60;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1, automatic_parallel_replicas_mode = 0,
    parallel_replicas_mark_segment_size = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
-- Small read tasks, so that a replica asks for them often.
SET merge_tree_min_read_task_size = 1,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1;

SELECT 'MergeTree', count() FROM t WHERE NOT ignore(arrayMap(i -> sipHash64(k, i), range(500)));

SELECT 'MergeTree in order', k FROM t WHERE NOT ignore(arrayMap(i -> sipHash64(k, i), range(500))) ORDER BY k LIMIT 204000, 3
SETTINGS optimize_read_in_order = 1;

SELECT 'urlCluster', count()
FROM
(
    SELECT x
    FROM urlCluster('test_cluster_one_shard_three_replicas_localhost', 'http://127.0.0.1:8123/?query=SELECT+number+%2B+{1..100}+FROM+numbers(500)', 'TSV', 'x UInt64')
    LIMIT 1000000
)
WHERE NOT ignore(arrayMap(i -> sipHash64(x, i), range(500)));

DROP TABLE t;
DROP WORKLOAD 06506_read_task_wl;
DROP RESOURCE 06506_read_task_cpu;
