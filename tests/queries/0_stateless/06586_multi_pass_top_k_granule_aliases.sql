-- The pilot adds two virtual columns to the read. A subquery alias may use either name.
SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_threads = 1, max_threads_min_free_memory_per_thread = 0, max_block_size = 64, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_bytes_to_sort = 0, collect_hash_table_stats_during_aggregation = 0;
SET query_plan_merge_expressions = 0;

DROP TABLE IF EXISTS t_topk_aliases;
CREATE TABLE t_topk_aliases (k UInt64, n UInt64) ENGINE = MergeTree ORDER BY n
SETTINGS storage_policy = 'default', index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_topk_aliases SELECT if(number % 10 = 0, 0, number), number FROM numbers(16896)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0, max_insert_threads = 1;

SELECT _part_index, count() AS c
FROM (SELECT concat('k', toString(k)) AS _part_index FROM t_topk_aliases)
GROUP BY _part_index ORDER BY c DESC LIMIT 1;

SELECT _part_granule_offset, count() AS c
FROM (SELECT concat('k', toString(k)) AS _part_granule_offset FROM t_topk_aliases)
GROUP BY _part_granule_offset ORDER BY c DESC LIMIT 1;

DROP TABLE t_topk_aliases;
