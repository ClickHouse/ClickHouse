-- A replica sends every group it has a row of, but rows that are read together are read by one replica. So the cost model
-- of automatic parallel replicas counts the blocks of the read a group has rows in, not its rows: the replicas do
-- divide the groups of a key that follows the order of the table, and such a query must be distributed.

DROP TABLE IF EXISTS t_groups_read_together;

CREATE TABLE t_groups_read_together (key UInt64, g UInt64, v UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';

-- 8 rows in a group, next to each other. `v` is a random number, so that it takes 8 bytes whatever the codec, and `g` takes
-- about a byte for a row.
INSERT INTO t_groups_read_together SELECT number, cityHash64(intDiv(number, 8)), cityHash64(number, 1) FROM numbers(1000000);
OPTIMIZE TABLE t_groups_read_together FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 8192, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;
SET max_threads = 4, optimize_aggregation_in_order = 0;

-- The query reads 9 bytes for a row and makes about 18 bytes of a group, 2.2 bytes for a row. With 4 threads and 3
-- replicas parallel replicas save 9 / 4 - 9 / 12 = 1.5 bytes of reading for a row. The replicas divide the groups,
-- so each sends 2.2 / 3 = 0.7 bytes for a row, less than that. Counted by the 8 rows of a group, a replica would send
-- 0.96 of the groups, 2.1 bytes for a row, and the query would stay on one replica.
-- The first run collects statistics, the next one decides from them.
SELECT g, sum(v) FROM t_groups_read_together GROUP BY g FORMAT Null SETTINGS log_comment = '06052_read_together_0_collect';
SELECT g, sum(v) FROM t_groups_read_together GROUP BY g FORMAT Null SETTINGS log_comment = '06052_read_together_1_estimated';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06052_read_together_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_groups_read_together;
