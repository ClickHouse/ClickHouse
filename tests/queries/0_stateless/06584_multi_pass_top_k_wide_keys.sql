-- The 20 longest runs of `g` contain only short keys. The second restricted pass must aggregate
-- the shorter runs, where wide grouping keys can force a spill even with fixed-size states.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 1, max_threads_min_free_memory_per_thread = 0, max_block_size = 1024, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 2097152;
SET max_bytes_before_external_group_by = 2097152, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_bytes_to_sort = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET collect_hash_table_stats_during_aggregation = 0;

DROP TABLE IF EXISTS t_wide;
CREATE TABLE t_wide (g UInt32, s Nullable(String)) ENGINE = MergeTree ORDER BY g
SETTINGS storage_policy = 'default', index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_wide
SELECT
    toUInt32(sqrt(number)) AS g,
    if(g >= 108, toString(number % 5), if(number % 2 = g % 2, 'winner', concat(repeat('x', 2048), toString(number))))
FROM numbers(16896)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0, max_insert_threads = 1;

-- Each run below 108 has 2g + 1 rows. The key `winner` holds g + 1 of them. The aggregate
-- `deltaSum` uses the classic aggregator, where spilling requires a two-level table.
SELECT g, s, count() AS c, deltaSum(toUInt64(g)) FROM t_wide GROUP BY g, s ORDER BY c DESC LIMIT 5 SETTINGS log_comment = 'wide_hot';
SELECT g, s, count() AS c, deltaSum(toUInt64(g)) FROM t_wide GROUP BY g, s ORDER BY c DESC LIMIT 5 SETTINGS adaptive_aggregator_top_k = 0;

SYSTEM FLUSH LOGS query_log;
SELECT
    ProfileEvents['AdaptiveAggregationMultiPassTopKRestrictedPasses'] AS restricted_passes,
    ProfileEvents['ExternalAggregationWritePart'] > 0 AS spilled
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'wide_hot';

DROP TABLE t_wide;
