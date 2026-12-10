-- A read in order is handed out part by part: a request of a replica takes marks of every part at once, at least
-- `merge_tree_min_read_task_size` of each. Automatic parallel replicas must not count the tasks over the marks of all
-- the parts together: a read of many parts that are each no bigger than that is taken whole by the first request, and
-- distributing it would leave it all to one replica.

DROP TABLE IF EXISTS t_ordered_small_parts;
DROP TABLE IF EXISTS t_ordered_one_part;

-- The same 256 marks in 32 parts of 8 marks and in one part.
CREATE TABLE t_ordered_small_parts (key UInt64, value String) ENGINE = MergeTree PARTITION BY intDiv(key, 512) ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';
CREATE TABLE t_ordered_one_part (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';

INSERT INTO t_ordered_small_parts SELECT number, randomString(200) FROM numbers(16384);
INSERT INTO t_ordered_one_part SELECT number, randomString(200) FROM numbers(16384);
OPTIMIZE TABLE t_ordered_one_part FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
-- One thread on each of 3 replicas needs 3 tasks. A task is 16 marks on a local disk and at most 42 (256 / 3 replicas
-- / 2) on a remote one: the part of 256 marks has at least 6 of them. The parts of 8 marks last for one request.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1024, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run of a query collects statistics, the second one decides. The queries differ so that each has its own
-- statistics.
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_small_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06047_read_small_parts_in_order_0';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_small_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06047_read_small_parts_in_order_1';
SELECT intDiv(key, 512) AS g, max(cityHash64(value)) FROM t_ordered_small_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 0, log_comment = '06047_read_small_parts_out_of_order_0';
SELECT intDiv(key, 512) AS g, max(cityHash64(value)) FROM t_ordered_small_parts GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 0, log_comment = '06047_read_small_parts_out_of_order_1';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_one_part GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06047_read_one_part_in_order_0';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_one_part GROUP BY g FORMAT Null SETTINGS optimize_aggregation_in_order = 1, log_comment = '06047_read_one_part_in_order_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06047_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_small_parts;
DROP TABLE t_ordered_one_part;
