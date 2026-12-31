-- A replica of a read with parallel replicas takes its share of the data from the coordinator in batches, a task for
-- each of its threads in a batch. `parallel_replicas_batches_per_replica` bounds a batch by a part of the share, and
-- `parallel_replicas_min_bytes_per_task` keeps a task from being smaller than a size in bytes. Both are seen in the
-- number of requests to the coordinator.

DROP TABLE IF EXISTS t_pr_batches;

CREATE TABLE t_pr_batches (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 16, index_granularity_bytes = '10M';

INSERT INTO t_pr_batches SELECT number, number FROM numbers(65536);
OPTIMIZE TABLE t_pr_batches FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 5, cluster_for_parallel_replicas = 'parallel_replicas';
SET max_threads = 2, max_threads_min_free_memory_per_thread = 0;
-- The table has 4096 marks. By these settings a task is the whole table, so only the bounds of this test limit it.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 65536, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 65536, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The share of each of the 5 replicas is 4096 / 5 = 819 marks.
-- Without a limit of the number of batches the share is divided by the number of replicas: 163 marks in a batch.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 0, parallel_replicas_min_bytes_per_task = 0, log_comment = '06501_batches_by_replicas';
-- With one batch for a replica a batch is the share.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 1, parallel_replicas_min_bytes_per_task = 0, log_comment = '06501_one_batch';
-- A minimum size of a task that is larger than the table makes a task as large as it is allowed to be: a half of
-- what a thread reads of the share, 204 marks, which is a batch of 408 marks for the two threads.
SELECT sum(value % 7) FROM t_pr_batches
SETTINGS parallel_replicas_batches_per_replica = 0, parallel_replicas_min_bytes_per_task = '1G', log_comment = '06501_min_bytes';

SET enable_parallel_replicas = 0;

SYSTEM FLUSH LOGS query_log;

-- `ParallelReplicasNumRequests` counts the announcements too, and the last request of a replica, which is answered
-- with nothing: two requests without marks for a replica that takes part, and the initiator always does. 4096 marks
-- need 26 batches of 163 marks at least, which is 28 requests or more. The larger batches are 5 and 10, or a few
-- more, as the last batch of a replica may be smaller: 15 batches at most, which is 25 requests or less.
SELECT log_comment, ProfileEvents['ParallelReplicasNumRequests'] > 26 AS many_requests
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment IN ('06501_batches_by_replicas', '06501_one_batch', '06501_min_bytes') AND type = 'QueryFinish' AND is_initial_query
ORDER BY log_comment;

DROP TABLE t_pr_batches;
