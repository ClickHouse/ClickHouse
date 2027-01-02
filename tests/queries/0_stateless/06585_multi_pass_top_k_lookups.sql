-- A lookup can return a different value for the same row after a reload. Two passes could
-- count that row in both the old and the new group. Only the plain query should take a pilot.
SET query_plan_enable_optimizations = 1, enable_adaptive_aggregator = 1, adaptive_aggregator_top_k = 1;
SET max_block_size = 256, max_threads = 1, max_threads_min_free_memory_per_thread = 0, optimize_aggregation_in_order = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;
SET use_query_condition_cache = 0, optimize_inverse_dictionary_lookup = 0, optimize_move_to_prewhere = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_to_sort = 0, aggregate_functions_null_for_empty = 0;

DROP DICTIONARY IF EXISTS d_topk;
DROP TABLE IF EXISTS t_topk_modes;
DROP TABLE IF EXISTS t_topk_lookup;
CREATE TABLE t_topk_lookup (k UInt64, n UInt64) ENGINE = MergeTree ORDER BY n
SETTINGS storage_policy = 'default', index_granularity = 16, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_topk_lookup SELECT number % 16, number FROM numbers(16896)
SETTINGS max_block_size = 65536, min_insert_block_size_rows = 65536, min_insert_block_size_bytes = 0, max_insert_threads = 1;

CREATE TABLE t_topk_modes (id UInt64, active UInt8) ENGINE = Join(ANY, LEFT, id);
INSERT INTO t_topk_modes SELECT number, number < 4 FROM numbers(16);
CREATE DICTIONARY d_topk (id UInt64, active UInt8) PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 't_topk_modes')) LIFETIME(0) LAYOUT(FLAT());

SELECT count() AS c FROM t_topk_lookup GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_lookup_01_plain';

SELECT dictGetUInt8('d_topk', 'active', k) AS g, count() AS c, sum(toUInt64(k < 4))
FROM t_topk_lookup GROUP BY g ORDER BY c DESC LIMIT 2 SETTINGS log_comment = 'topk_lookup_02_before';
TRUNCATE TABLE t_topk_modes;
INSERT INTO t_topk_modes SELECT number, number < 10 FROM numbers(16);
SYSTEM RELOAD DICTIONARY d_topk;
SELECT dictGetUInt8('d_topk', 'active', k) AS g, count() AS c, sum(toUInt64(k < 4))
FROM t_topk_lookup GROUP BY g ORDER BY c DESC LIMIT 2 SETTINGS log_comment = 'topk_lookup_03_after';

SELECT count() AS c FROM t_topk_lookup PREWHERE joinGet('t_topk_modes', 'active', k)
GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_lookup_04_prewhere';
SELECT count() AS c FROM t_topk_lookup WHERE arrayExists(x -> dictGetUInt8('d_topk', 'active', x), [k])
GROUP BY k ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_lookup_05_lambda';

-- The block can also affect the result even when the function is deterministic.
SELECT count() AS c FROM t_topk_lookup GROUP BY isDynamicElementInSharedData(CAST(k AS Dynamic))
ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'topk_lookup_06_block';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AdaptiveAggregationMultiPassTopKPilotPasses'] FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, 'topk_lookup_')
ORDER BY log_comment;

DROP DICTIONARY d_topk;
DROP TABLE t_topk_modes;
DROP TABLE t_topk_lookup;
