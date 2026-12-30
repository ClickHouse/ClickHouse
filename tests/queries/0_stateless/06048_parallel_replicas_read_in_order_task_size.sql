-- The replicas take a read in order from the coordinator in tasks, as they do a read out of order, and the task size has
-- the same bound: a share of the read small enough for every replica to get some. Otherwise the first request of a
-- stream would take all that the stream has, and the replica that asks first would read everything.

DROP TABLE IF EXISTS t_read_in_order_task_size;

CREATE TABLE t_read_in_order_task_size (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 16, index_granularity_bytes = '10M';

-- Insert one part at once: rewriting it with `OPTIMIZE FINAL` takes minutes with remote disks and sanitizers.
INSERT INTO t_read_in_order_task_size SELECT number, number FROM numbers(65536)
SETTINGS max_insert_threads = 1, max_block_size = 65536, max_insert_block_size = 65536,
    min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4, optimize_aggregation_in_order = 1;
-- The table has 4096 marks, 1024 for each of the 4 streams, and a stream reads 1024 marks at a time. The bound is
-- 4096 / 3^2 marks for a request of all the streams of a replica, 113 marks for a stream.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 16384, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 16384, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

SELECT intDiv(key, 1024) AS g, sum(value) FROM t_read_in_order_task_size GROUP BY g FORMAT Null SETTINGS log_comment = '06048_bounded';

SET enable_parallel_replicas = 0;

SYSTEM FLUSH LOGS query_log;

-- `ParallelReplicasNumRequests` counts announcements too. For each stream every replica sends one announcement and one
-- last request that is answered with nothing: 6 requests without marks. The 1024 marks of a stream need
-- ceil(1024 / 113) = 10 more, so 4 * 10 is a lower bound; without the bound a stream would take them in one.
SELECT ProfileEvents['ParallelReplicasNumRequests'] >= 4 * 10 AS many_requests
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment = '06048_bounded' AND type = 'QueryFinish';

DROP TABLE t_read_in_order_task_size;
