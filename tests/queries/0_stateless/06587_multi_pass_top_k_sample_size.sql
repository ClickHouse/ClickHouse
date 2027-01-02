-- Each sampled granule has eight rows of the winner and seven wide keys with eight rows each.
-- The wide keys survive the prefilter. Together they exceed the pilot's memory budget.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 1, max_threads_min_free_memory_per_thread = 0, max_block_size = 64, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_bytes_to_sort = 0, collect_hash_table_stats_during_aggregation = 0;
SET force_primary_key_reverse_order = 0, short_circuit_function_evaluation = 'force_enable';
SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 0;
SET max_bytes_before_external_group_by = 4194304, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

DROP TABLE IF EXISTS t_topk_sample;
CREATE TABLE t_topk_sample (n UInt64) ENGINE = MergeTree ORDER BY n
SETTINGS storage_policy = 'default', index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_topk_sample SELECT number FROM numbers(67584)
SETTINGS max_block_size = 100000, min_insert_block_size_rows = 100000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

SELECT if(n % 2048 BETWEEN 8 AND 63, concat(repeat('x', 147456), toString(intDiv(n, 8))), 'winner') AS k, count() AS c
FROM t_topk_sample GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_wide_sample';

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['AdaptiveAggregationMultiPassTopKPilotPasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKCandidatePasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKDeclines'],
    ProfileEvents['ExternalAggregationWritePart'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'topk_wide_sample';

DROP TABLE t_topk_sample;
