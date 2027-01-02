-- Tags: no-fasttest
-- The server needs the `s3_no_cache` policy and MinIO.

-- The first run over uncached remote data learns from the ordinary result. Only the repeat tries the learned keys.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET use_query_condition_cache = 0, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_bytes_to_sort = 0;
SET collect_hash_table_stats_during_aggregation = 1, adaptive_aggregator_top_k_cache_candidates = 1;

DROP TABLE IF EXISTS t_topk_remote;
CREATE TABLE t_topk_remote (k UInt64, n UInt64) ENGINE = MergeTree ORDER BY n
SETTINGS storage_policy = 's3_no_cache', index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_topk_remote SELECT if(number % 10 = 0, 0, number), number FROM numbers(16896)
SETTINGS max_block_size = 100000, min_insert_block_size_rows = 100000, min_insert_block_size_bytes = 0, max_insert_threads = 1;

SELECT k, count() AS c FROM t_topk_remote GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_s3_01_off', collect_hash_table_stats_during_aggregation = 0;
SELECT k, count() AS c FROM t_topk_remote GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_s3_02_learn';
SELECT k, count() AS c FROM t_topk_remote GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_s3_03_prove';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
    ProfileEvents['AdaptiveAggregationMultiPassTopKPilotPasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKCandidatePasses'],
    ProfileEvents['AdaptiveAggregationMultiPassTopKFallbackPasses']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND startsWith(log_comment, 'topk_s3_')
ORDER BY log_comment;

DROP TABLE t_topk_remote;
