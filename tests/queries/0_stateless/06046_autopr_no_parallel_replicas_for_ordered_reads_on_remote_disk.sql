-- Tags: no-fasttest
-- no-fasttest: requires s3 storage

-- A read in order is split between the streams, and each split is read through a pool of its own. Without the bound
-- on the task size (`parallel_replicas_bound_read_task_size`), for a part on a remote disk such a pool makes its tasks
-- as big as `merge_tree_min_bytes_per_task_for_remote_reading` allows, up to half of what a replica would read of the
-- whole read: more than a split holds. How big they get depends on the columns the pool reads first, e.g. the mask of
-- deleted rows. Automatic parallel replicas must not count on small tasks there, otherwise the read is distributed
-- and the first replica takes it all. With the bound a read in order is counted as any other.

DROP TABLE IF EXISTS t_ordered_remote;

CREATE TABLE t_ordered_remote (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS storage_policy = 's3_cache', index_granularity = 128, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0;

INSERT INTO t_ordered_remote SELECT number, randomString(100) FROM numbers(49152);
OPTIMIZE TABLE t_ordered_remote FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 8, optimize_move_to_prewhere = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
-- The table has 384 marks of about 13 KiB, and 8 threads on each of 3 replicas need 24 tasks. A task is at least 8
-- marks, which gives 48 of them.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 0, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;
SET parallel_replicas_bound_read_task_size = 0;

-- The first run of a query collects statistics, the second one decides. The queries differ so that each has its own
-- statistics.

-- 2 MiB for a task: a pool of a split makes tasks of 64 marks (384 / 3 replicas / 2), which gives 6 of them.
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '2Mi', log_comment = '06046_ordered_remote_big_tasks_0';
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '2Mi', log_comment = '06046_ordered_remote_big_tasks_1';

-- 64 KiB for a task would leave the tasks at 8 marks by the size of `value`. With a deleted row a pool reads the
-- mask first and sizes the tasks by it, which makes them 64 marks again.
DELETE FROM t_ordered_remote WHERE key = 0 SETTINGS lightweight_deletes_sync = 2;

SELECT intDiv(key, 2048) AS g, max(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', log_comment = '06046_ordered_remote_deleted_mask_0';
SELECT intDiv(key, 2048) AS g, max(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', log_comment = '06046_ordered_remote_deleted_mask_1';

-- Out of order every stream of every replica gets two tasks, whatever sizes them.
SELECT intDiv(key, 1024) AS g, min(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 0, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', log_comment = '06046_ordered_remote_out_of_order_0';
SELECT intDiv(key, 1024) AS g, min(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 0, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', log_comment = '06046_ordered_remote_out_of_order_1';

-- With the bound the tasks of a read in order are 8 marks whatever the pool reads first.
SELECT intDiv(key, 512) AS g, any(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', parallel_replicas_bound_read_task_size = 1, log_comment = '06046_ordered_remote_bounded_0';
SELECT intDiv(key, 512) AS g, any(cityHash64(value)) FROM t_ordered_remote GROUP BY g FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, merge_tree_min_bytes_per_task_for_remote_reading = '64Ki', parallel_replicas_bound_read_task_size = 1, log_comment = '06046_ordered_remote_bounded_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06046_ordered_remote_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_remote;
