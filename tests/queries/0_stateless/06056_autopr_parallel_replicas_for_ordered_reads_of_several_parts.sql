-- With the local plan a read in order has a pool for every stream, and a request of a replica takes a task from every
-- part of that pool only. Automatic parallel replicas must count the tasks of every pool: a read of several big parts
-- has enough of them for every stream of every replica although no single part has.

DROP TABLE IF EXISTS t_ordered_several_parts;

-- 8 parts of 128 marks.
CREATE TABLE t_ordered_several_parts (key UInt64, value String) ENGINE = MergeTree PARTITION BY intDiv(key, 8192) ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';
INSERT INTO t_ordered_several_parts SELECT number, randomString(200) FROM numbers(65536);

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4, max_streams_to_max_threads_ratio = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
-- 4 streams on each of 3 replicas need 12 tasks. A task is 16 marks on a local disk and at most 32 on a remote one.
-- Every stream reads 2 parts, so the 4 pools have 4 * 128 marks in tasks, at least 16 of them. One part has at most 8.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1024, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run collects statistics, the second one decides.
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_several_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06056_read_several_parts_in_order_0';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_several_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06056_read_several_parts_in_order_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06056_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_several_parts;
