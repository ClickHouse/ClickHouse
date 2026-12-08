-- With the local plan a read in order has a pool for every stream, and automatic parallel replicas count the tasks of
-- every pool. They must count the pools as the read makes them: a stream does not take or leave a piece of a part
-- smaller than `merge_tree_min_rows_for_concurrent_read`, so the streams do not get equal shares of the marks, and a
-- pool of one part lasts for fewer requests than a pool of two.

DROP TABLE IF EXISTS t_ordered_uneven_streams;

-- 3 parts of 64 marks.
CREATE TABLE t_ordered_uneven_streams (key UInt64, value String) ENGINE = MergeTree PARTITION BY intDiv(key, 4096) ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';
INSERT INTO t_ordered_uneven_streams SELECT number, randomString(200) FROM numbers(12288);
OPTIMIZE TABLE t_ordered_uneven_streams FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 2, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 2, max_streams_to_max_threads_ratio = 1, optimize_aggregation_in_order = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
-- 2 streams on each of 2 replicas need 4 tasks. A stream would get 96 marks, but a piece of 32 marks is less than the
-- 64 of `merge_tree_min_rows_for_concurrent_read`: one stream reads two parts and the other one. The two parts give
-- 32 marks each to a request and last for 2 requests, the one part gives 64 and lasts for one. Cut at 96 marks, both
-- streams would have two pieces and 2 requests.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 4096, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 4096, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run collects statistics, the second one decides.
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_uneven_streams GROUP BY g FORMAT Null SETTINGS log_comment = '06071_read_uneven_streams_in_order_0';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_uneven_streams GROUP BY g FORMAT Null SETTINGS log_comment = '06071_read_uneven_streams_in_order_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06071_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_uneven_streams;
