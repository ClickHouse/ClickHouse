-- Parallel replicas finish the aggregation on the initiator (`MergingAggregatedStep`), which selects the best groups of
-- each bucket by the result of the rank aggregate. It must return what a single replica returns.
-- Every group has 20 rows, and the sums of `v` are distinct, so the top has no ties.

DROP TABLE IF EXISTS t_bucket_top_k_result_parallel_replicas;
CREATE TABLE t_bucket_top_k_result_parallel_replicas (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_bucket_top_k_result_parallel_replicas
SELECT number % 30000 AS k, toInt64((number * 2654435761) % 1000003) * 1000000 + k AS v FROM numbers(600000);

SET enable_analyzer = 1;
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 1;
SET automatic_parallel_replicas_mode = 0, serialize_query_plan = 0, distributed_aggregation_memory_efficient = 0;
SET query_plan_aggregation_bucket_top_k = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
-- A partial aggregation that reads in one stream is single-level, and the initiator merges it without buckets, so the
-- replicas read in several streams at any granularity.
SET merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1;
-- The in-order aggregation and the memory-bound merging have no selection to run.
SET optimize_aggregation_in_order = 0, enable_memory_bound_merging_of_aggregation_results = 0;
-- The adaptive tables freeze at once, so the replicas send two-level partial results, and neither hash-table statistics
-- nor spilling change the conversion.
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 0;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The initiator does not select under a group limit in `throw` mode, which the test server profile sets.
SET max_rows_to_group_by = 0;

SELECT 'parallel replicas', groupArray((k, r)) FROM (
    SELECT k, sum(v) AS r FROM t_bucket_top_k_result_parallel_replicas GROUP BY k ORDER BY r DESC LIMIT 10)
SETTINGS log_comment = '05911_aggregation_bucket_top_k_by_result_parallel_replicas_on';
SELECT 'one replica', groupArray((k, r)) FROM (
    SELECT k, sum(v) AS r FROM t_bucket_top_k_result_parallel_replicas GROUP BY k ORDER BY r DESC LIMIT 10)
SETTINGS enable_parallel_replicas = 0;

SYSTEM FLUSH LOGS query_log;
-- A fallback to a local aggregation selects too, so the query must also have used the replicas.
SELECT 'selected', ProfileEvents['AggregationBucketTopKConversions'] > 0, ProfileEvents['ParallelReplicasUsedCount'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment = '05911_aggregation_bucket_top_k_by_result_parallel_replicas_on';

DROP TABLE t_bucket_top_k_result_parallel_replicas;
