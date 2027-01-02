-- Completed mutations remain in the snapshot. Only a command still applied during the read prevents another pass.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET use_query_condition_cache = 0, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_bytes_to_sort = 0;
SET collect_hash_table_stats_during_aggregation = 0;
-- The byte estimate must also ignore completed commands.
SET max_bytes_to_read = 1000000000;

DROP TABLE IF EXISTS t_topk_mutations;
CREATE TABLE t_topk_mutations (k UInt64, n UInt64, v UInt8) ENGINE = MergeTree ORDER BY n
SETTINGS storage_policy = 'default', index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_topk_mutations SELECT if(number % 10 = 0, 0, number), number, 1 FROM numbers(16896)
SETTINGS max_block_size = 100000, min_insert_block_size_rows = 100000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

ALTER TABLE t_topk_mutations DROP COLUMN v SETTINGS mutations_sync = 2;
SELECT k, count() AS c FROM t_topk_mutations GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_mut_01_drop';

ALTER TABLE t_topk_mutations UPDATE k = 0 WHERE n = 7 SETTINGS mutations_sync = 2;
SELECT k, count() AS c FROM t_topk_mutations GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_mut_02_update', apply_mutations_on_fly = 1;

-- The seed and the input must assign both signs of zero to one cell, as the aggregation does.
SELECT count() AS c FROM t_topk_mutations
GROUP BY if(n % 10 = 0, reinterpretAsFloat64(bitShiftLeft(toUInt64(n % 20 = 0), 63)), toFloat64(n + 1))
ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_mut_03_signed_zero';

SYSTEM STOP MERGES t_topk_mutations;
ALTER TABLE t_topk_mutations UPDATE k = 0 WHERE n = 8 SETTINGS mutations_sync = 0;
SELECT k, count() AS c FROM t_topk_mutations GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_mut_04_pending', apply_mutations_on_fly = 1;
SYSTEM START MERGES t_topk_mutations;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
    ProfileEvents['AdaptiveAggregationMultiPassTopKPilotPasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKCandidatePasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKFallbackPasses']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND startsWith(log_comment, 'topk_mut_')
ORDER BY log_comment;

DROP TABLE t_topk_mutations;
