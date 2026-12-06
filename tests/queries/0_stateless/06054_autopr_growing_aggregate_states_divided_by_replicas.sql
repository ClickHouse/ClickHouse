-- A replica sends every group it has a row of, but a state that holds the values of its group, like the one of
-- `groupArray`, is as big as the rows the replica has of the group. So the cost model of automatic parallel replicas
-- must take it that the replicas divide such states between them even when every replica sends every group.

DROP TABLE IF EXISTS t_growing_states;

CREATE TABLE t_growing_states (key UInt64, g UInt64, v UInt64) ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';

-- 16 rows in a group, spread over the table. Both columns are random numbers, so that they take 8 bytes whatever the codec.
INSERT INTO t_growing_states SELECT number, cityHash64(cityHash64(number) % 62500), cityHash64(number, 1) FROM numbers(1000000);
OPTIMIZE TABLE t_growing_states FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 8192, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;
SET max_threads = 2, optimize_aggregation_in_order = 0;

-- The query reads 16 bytes for a row and sends the 8 bytes of every value of `v` in the states. With 2 threads and 3
-- replicas parallel replicas save 16 / 2 - 16 / 6 = 5.3 bytes of reading for a row. The replicas divide the values,
-- so each sends about 3 bytes for a row, less than that. Counted as sent whole by every replica that has the group,
-- which is every replica, the states would be 8.5 bytes for a row, and the query would stay on one replica.
-- The first run collects statistics, the next one decides from them.
SELECT g, groupArray(v) FROM t_growing_states GROUP BY g FORMAT Null SETTINGS log_comment = '06054_growing_states_0_collect';
SELECT g, groupArray(v) FROM t_growing_states GROUP BY g FORMAT Null SETTINGS log_comment = '06054_growing_states_1_estimated';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06054_growing_states_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_growing_states;
