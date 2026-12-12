-- A replica asks the coordinator for a task for every stream it reads with, and there can be more streams than
-- `max_threads` (`max_streams_to_max_threads_ratio`). Automatic parallel replicas must count the tasks against the
-- streams: a read with a task for every thread of every replica but not for every stream is taken whole by the first
-- request.

DROP TABLE IF EXISTS t_tasks_and_streams;

CREATE TABLE t_tasks_and_streams (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 128, index_granularity_bytes = '10M';

INSERT INTO t_tasks_and_streams SELECT number, randomString(1000) FROM numbers(12288);
OPTIMIZE TABLE t_tasks_and_streams FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4, max_streams_for_merge_tree_reading = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
-- The table has 96 marks, 12 tasks of 8 marks. 4 streams on each of 3 replicas need 12 of them, 12 streams need 36.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 0, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run of a query collects statistics, the second one decides. The queries differ so that each has its own
-- statistics.
SELECT sum(cityHash64(value)) FROM t_tasks_and_streams FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 1, log_comment = '06051_read_4_streams_0';
SELECT sum(cityHash64(value)) FROM t_tasks_and_streams FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 1, log_comment = '06051_read_4_streams_1';
SELECT max(cityHash64(value)) FROM t_tasks_and_streams FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 3, log_comment = '06051_read_12_streams_0';
SELECT max(cityHash64(value)) FROM t_tasks_and_streams FORMAT Null SETTINGS max_streams_to_max_threads_ratio = 3, log_comment = '06051_read_12_streams_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06051_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_tasks_and_streams;
