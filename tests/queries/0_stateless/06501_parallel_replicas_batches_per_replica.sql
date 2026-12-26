-- A replica of a read with parallel replicas takes its share of the data from the coordinator in batches, a task for
-- each of its threads in a batch. `parallel_replicas_batches_per_replica` bounds a batch by a part of the share, and
-- `parallel_replicas_min_bytes_per_task` keeps a task from being smaller than a size in bytes. Both are seen in the
-- number of requests to the coordinator.

DROP TABLE IF EXISTS t_pr_batches;

CREATE TABLE t_pr_batches (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 16, index_granularity_bytes = '10M';

INSERT INTO t_pr_batches SELECT number, number FROM numbers(1048576);
OPTIMIZE TABLE t_pr_batches FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 11, cluster_for_parallel_replicas = 'parallel_replicas';
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0;
-- The table has 65536 marks. By these settings a task is the whole table, so only the bounds of this test limit it.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 1048576, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1048576, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The share of each of the 11 replicas is 65536 / 11 = 5957 marks.
-- Without a limit of the number of batches the share is divided by the number of replicas: 541 marks in a batch.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 0, parallel_replicas_min_bytes_per_task = 0, log_comment = '06501_batches_by_replicas';
-- With two batches for a replica a batch is 2978 marks.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 2, parallel_replicas_min_bytes_per_task = 0, log_comment = '06501_two_batches';
-- A minimum size of a task that is larger than the table makes a task as large as it is allowed to be: a half of
-- what a thread reads of the share, 744 marks, which is a batch of 2976 marks for the four threads.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 0, parallel_replicas_min_bytes_per_task = '1G', log_comment = '06501_min_bytes';

SET enable_parallel_replicas = 0;

SYSTEM FLUSH LOGS query_log;

-- `ParallelReplicasNumRequests` counts the announcements too, and the last request of a replica, which is answered
-- with nothing: two requests without marks for a replica. 65536 marks need 122 batches of 541 marks at least, and
-- 22 batches of 2978 marks, or a few more: the last batch of a replica may be smaller.
SELECT log_comment,
    ProfileEvents['ParallelReplicasNumRequests'] >= 122 AS many_requests,
    ProfileEvents['ParallelReplicasNumRequests'] <= 70 AS few_requests
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('06501_batches_by_replicas', '06501_two_batches', '06501_min_bytes') AND type = 'QueryFinish' AND is_initial_query
ORDER BY log_comment;

DROP TABLE t_pr_batches;
