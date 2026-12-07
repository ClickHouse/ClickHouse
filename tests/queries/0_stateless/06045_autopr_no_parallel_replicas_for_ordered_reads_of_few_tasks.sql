-- A read in order is handed out by pools of its own. Their tasks have the same bound as those of a read out of order
-- (`parallel_replicas_bound_read_task_size`), and automatic parallel replicas count them the same. Without the bound
-- they are of the size a single replica uses, and the model must count those: the read that has a task for every
-- thread of every replica has less than one then, and distributing it would leave it all to one replica.

DROP TABLE IF EXISTS t_ordered_read;

CREATE TABLE t_ordered_read (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';

INSERT INTO t_ordered_read SELECT intDiv(number, 6400), randomPrintableASCII(1000) FROM numbers(51200);

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
-- The table has 800 marks. A single replica reads in tasks of 2560 marks, on local and remote disks alike. Parallel
-- replicas read in tasks of 32 marks, which gives 25 of them, and 4 threads on each of 3 replicas need 12.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 163840, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 163840, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run of a query collects statistics, the second one decides. The queries differ so that each has its own
-- statistics.
SELECT key, sum(cityHash64(value)) FROM t_ordered_read GROUP BY key FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06045_read_in_order_0';
SELECT key, sum(cityHash64(value)) FROM t_ordered_read GROUP BY key FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06045_read_in_order_1';
SELECT key, max(cityHash64(value)) FROM t_ordered_read GROUP BY key FORMAT Null SETTINGS optimize_aggregation_in_order = 0, log_comment = '06045_read_out_of_order_0';
SELECT key, max(cityHash64(value)) FROM t_ordered_read GROUP BY key FORMAT Null SETTINGS optimize_aggregation_in_order = 0, log_comment = '06045_read_out_of_order_1';
SELECT intDiv(key, 2) AS g, min(cityHash64(value)) FROM t_ordered_read GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, parallel_replicas_bound_read_task_size = 0, log_comment = '06045_read_in_order_not_bounded_0';
SELECT intDiv(key, 2) AS g, min(cityHash64(value)) FROM t_ordered_read GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, parallel_replicas_bound_read_task_size = 0, log_comment = '06045_read_in_order_not_bounded_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06045_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_read;
