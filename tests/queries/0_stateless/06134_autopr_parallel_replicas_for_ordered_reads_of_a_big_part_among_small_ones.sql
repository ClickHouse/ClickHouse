-- A read in order with one stream has one pool of all its parts, and a request to it takes marks of every part at once.
-- So the pool has tasks for as long as its biggest part lasts, and automatic parallel replicas must count them so:
-- counted in the tasks of an average part, a big part among many small ones is never distributed.

DROP TABLE IF EXISTS t_ordered_big_part_among_small;

-- One part of 512 marks and 31 parts of one mark.
CREATE TABLE t_ordered_big_part_among_small (key UInt64, value String) ENGINE = MergeTree
PARTITION BY if(key < 32768, 0, intDiv(key - 32768, 64) + 1) ORDER BY key
SETTINGS index_granularity = 64, index_granularity_bytes = '10M';
INSERT INTO t_ordered_big_part_among_small SELECT number, randomString(200) FROM numbers(34752);
OPTIMIZE TABLE t_ordered_big_part_among_small FINAL;

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_threads = 1, optimize_aggregation_in_order = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 0, automatic_parallel_replicas_ignore_thresholds = 0;
-- One thread on each of 3 replicas needs 3 tasks. A request may take 128 marks, which the 32 parts share: 8 marks of
-- each. The first request takes all of the small parts, and the big part lasts for 64 requests. An average part has
-- 16 marks and would last for 2.
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1024, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;

-- The first run collects statistics, the second one decides.
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_big_part_among_small GROUP BY g FORMAT Null SETTINGS log_comment = '06134_read_big_part_among_small_0';
SELECT intDiv(key, 512) AS g, sum(cityHash64(value)) FROM t_ordered_big_part_among_small GROUP BY g FORMAT Null SETTINGS log_comment = '06134_read_big_part_among_small_1';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['RuntimeDataflowStatisticsInputBytes'] > 0 AS stats_collected, ProfileEvents['ParallelReplicasUsedCount'] > 0 AS pr_used
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE AND current_database = currentDatabase()
    AND log_comment LIKE '06134_read_%' AND type = 'QueryFinish'
ORDER BY log_comment
FORMAT TSVWithNames;

DROP TABLE t_ordered_big_part_among_small;
