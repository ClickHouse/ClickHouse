-- A request of a read in order takes a task from every part of its pool at once, so the parts share the bound of a
-- task. Otherwise a read of many parts, each within the bound, would be taken whole by the first request.

DROP TABLE IF EXISTS t_read_in_order_several_parts;

CREATE TABLE t_read_in_order_several_parts (p UInt64, key UInt64, value UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY key
SETTINGS index_granularity = 16, index_granularity_bytes = '10M';

INSERT INTO t_read_in_order_several_parts SELECT intDiv(number, 1024), number % 1024, number FROM numbers(16384);
OPTIMIZE TABLE t_read_in_order_several_parts FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 1, optimize_aggregation_in_order = 1;
-- The table has 16 parts of 64 marks, 1024 marks in all. The bound is 128 marks for a request of a replica, the
-- smallest it can be, which leaves 8 marks for each part.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 16384, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 16384, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

SELECT key, sum(value) FROM t_read_in_order_several_parts GROUP BY key FORMAT Null SETTINGS log_comment = '06057_local_plan';
SELECT key, sum(value) FROM t_read_in_order_several_parts GROUP BY key FORMAT Null SETTINGS parallel_replicas_local_plan = 0, log_comment = '06057_no_local_plan';
-- Without the local plan one pool reads all the parts with all the threads, and the bound must not grow with them.
SELECT key, sum(value) FROM t_read_in_order_several_parts GROUP BY key FORMAT Null SETTINGS parallel_replicas_local_plan = 0, max_threads = 16, log_comment = '06057_no_local_plan_16_threads';

SET enable_parallel_replicas = 0;

SYSTEM FLUSH LOGS query_log;

-- The 1024 marks need at least 8 requests of 128; with a task of 128 marks for every part one request would take them.
SELECT log_comment, ProfileEvents['ParallelReplicasNumRequests'] >= 8 AS many_requests
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('06057_local_plan', '06057_no_local_plan', '06057_no_local_plan_16_threads') AND type = 'QueryFinish'
ORDER BY log_comment;

DROP TABLE t_read_in_order_several_parts;
