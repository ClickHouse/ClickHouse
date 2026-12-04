-- Automatic parallel replicas must not distribute a read of few marks, however many bytes it has: the read is handed
-- out in tasks of at least `merge_tree_min_read_task_size` marks, and a read with fewer tasks than `max_threads`
-- already runs all of them at once on one node. Both tables hold the same wide rows and differ only in the number
-- of marks.

DROP TABLE IF EXISTS t_few_marks;
DROP TABLE IF EXISTS t_many_marks;

CREATE TABLE t_few_marks (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 2000, index_granularity_bytes = '10M';
CREATE TABLE t_many_marks (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 20, index_granularity_bytes = '10M';

INSERT INTO t_few_marks SELECT number, randomPrintableASCII(1000) FROM numbers(20000);
INSERT INTO t_many_marks SELECT * FROM t_few_marks;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- Only the cap on reading threads decides here, and the bytes allow about 10 threads in both tables.
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
SET merge_tree_min_bytes_per_task_for_remote_reading = '2M';
-- A task is 8 marks, on local and remote disks alike: 10 marks give 2 tasks, 1000 marks give 125.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 0, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run of a query collects statistics, the second one decides.
SELECT sum(cityHash64(value)) FROM t_few_marks FORMAT Null SETTINGS log_comment = '06035_read_few_marks_0';
SELECT sum(cityHash64(value)) FROM t_few_marks FORMAT Null SETTINGS log_comment = '06035_read_few_marks_1';
SELECT sum(cityHash64(value)) FROM t_many_marks FORMAT Null SETTINGS log_comment = '06035_read_many_marks_0';
SELECT sum(cityHash64(value)) FROM t_many_marks FORMAT Null SETTINGS log_comment = '06035_read_many_marks_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06035_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_few_marks;
DROP TABLE t_many_marks;
