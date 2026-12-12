-- The replicas of an aggregation divide the groups between them only if no group has rows on two replicas. With a key
-- that does not follow the order of the table every replica has rows of most groups and sends them all, and the cost
-- model of automatic parallel replicas must count that: counted as divided, the output is taken for a third of what
-- three replicas really send, and a query that is slower with parallel replicas is distributed.

DROP TABLE IF EXISTS t_groups_per_replica;

CREATE TABLE t_groups_per_replica (key UInt64, g UInt64, v UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';

-- 8 rows in a group, spread over the table. Both columns are random numbers, so that they take 8 bytes whatever the codec.
INSERT INTO t_groups_per_replica SELECT number, cityHash64(cityHash64(number) % 125000), cityHash64(number, 1) FROM numbers(1000000);
OPTIMIZE TABLE t_groups_per_replica FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 4, optimize_aggregation_in_order = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 8192, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The query reads 16 bytes for a row and makes about 40 bytes of a group, 5 bytes for a row. With 4 threads and 3
-- replicas parallel replicas save 16 / 4 - 16 / 12 = 2.7 bytes of reading for a row. If the replicas divided the
-- groups, each would send 5 / 3 = 1.7 bytes for a row, less than that. A replica has a row of a group of 8 rows with
-- probability 1 - (2 / 3)^8 = 0.96, so it sends 4.8 bytes for a row, more than that.
-- The first run collects statistics, the next ones decide from them.
SELECT g, sum(v), min(v), max(v) FROM t_groups_per_replica GROUP BY g FORMAT Null SETTINGS log_comment = '06050_groups_0_collect';
SELECT g, sum(v), min(v), max(v) FROM t_groups_per_replica GROUP BY g FORMAT Null SETTINGS log_comment = '06050_groups_1_estimated';
SELECT g, sum(v), min(v), max(v) FROM t_groups_per_replica GROUP BY g FORMAT Null SETTINGS automatic_parallel_replicas_estimate_groups_per_replica = 0, log_comment = '06050_groups_2_divided';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06050_groups_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_groups_per_replica;
