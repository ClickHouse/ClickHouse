-- Tags: no-fasttest
-- no-fasttest: requires s3 storage

-- A read in order is handed out part by part, so automatic parallel replicas count its tasks in the marks of the
-- biggest part. For parts on a remote disk a pool makes its tasks as big as
-- `merge_tree_min_bytes_per_task_for_remote_reading` allows, up to half of what a stream of a replica would read. The
-- parts must be counted in tasks of that size: counted in the smallest tasks, parts that last for fewer requests than
-- there are replicas pass, the read is distributed, and the first two requests take all of it.

DROP TABLE IF EXISTS t_ordered_remote_small_parts;
DROP TABLE IF EXISTS t_ordered_remote_one_part;

-- The same 256 marks in 8 parts of 32 marks and in one part.
CREATE TABLE t_ordered_remote_small_parts (key UInt64, value String) ENGINE = MergeTree PARTITION BY intDiv(key, 4096) ORDER BY key
SETTINGS storage_policy = 's3_cache', index_granularity = 128, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0;
CREATE TABLE t_ordered_remote_one_part (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS storage_policy = 's3_cache', index_granularity = 128, index_granularity_bytes = '10M', min_bytes_for_wide_part = 0;

INSERT INTO t_ordered_remote_small_parts SELECT number, randomString(100) FROM numbers(32768);
OPTIMIZE TABLE t_ordered_remote_small_parts FINAL;
INSERT INTO t_ordered_remote_one_part SELECT number, randomString(100) FROM numbers(32768);
OPTIMIZE TABLE t_ordered_remote_one_part FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 1, optimize_move_to_prewhere = 0, optimize_aggregation_in_order = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
-- One thread on each of 3 replicas needs 3 tasks. A task is at least 8 marks, and with 2 MiB for a task the pool
-- makes it 42 marks (256 / 3 replicas / 2): the part of 256 marks has 6 of them. The 8 parts of 32 marks share a
-- request of 128 marks, 16 marks of each, and last for 2 requests, though for 4 requests of tasks of 8 marks.
SET merge_tree_min_read_task_size = 8, merge_tree_min_bytes_per_task_for_remote_reading = '2Mi';
SET merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 0, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run of a query collects statistics, the second one decides.
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote_small_parts GROUP BY g FORMAT Null SETTINGS log_comment = '06049_read_small_parts_0';
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote_small_parts GROUP BY g FORMAT Null SETTINGS log_comment = '06049_read_small_parts_1';
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote_one_part GROUP BY g FORMAT Null SETTINGS log_comment = '06049_read_one_part_0';
SELECT intDiv(key, 4096) AS g, sum(cityHash64(value)) FROM t_ordered_remote_one_part GROUP BY g FORMAT Null SETTINGS log_comment = '06049_read_one_part_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06049_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_remote_small_parts;
DROP TABLE t_ordered_remote_one_part;
