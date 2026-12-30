SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- These keys fill three quarters of the bitmap. An offset identifies a key exactly.
SELECT count(), sum(k)
FROM (SELECT toUInt32(number % 196608) AS k FROM numbers_mt(1572864) GROUP BY k)
SETTINGS log_comment = '06526 bitmap';

-- One in five rows has a unique key. Each of the other keys appears 96 times.
-- A fingerprint collision may admit an extra key but must never drop a row.
SELECT count(), countIf(c = 1), countIf(c = 96), sum(c)
FROM
(
    SELECT toUInt32(if(number % 5 = 0, number + 32768, number % 32768)) AS k, count() AS c
    FROM numbers_mt(3932160) GROUP BY k
)
SETTINGS log_comment = '06526 sparse';

-- A new winner keeps its own count. Further rows can still add to the first record.
-- All 48 rows per key arrive before the full sampling window ends.
SELECT count(), min(c), max(c), countIf(best = k + 2097152)
FROM
(
    SELECT toUInt32(number % 65536) AS k, count() AS c,
        argMax(number, if(number >= 2097152 AND number < 2162688, 1, -toInt64(number))) AS best
    FROM numbers_mt(3145728) GROUP BY k
)
SETTINGS log_comment = '06526 mixed';

-- Only half the rows can repeat, but each skipped record saves a wide argument.
SELECT count(), countIf(toUInt64(best) = k * 2 + 1)
FROM
(
    SELECT toUInt32(if(number % 2 = 0, 65536 + number, intDiv(number, 2) % 32768)) AS k,
        argMax(toUInt256(number), -toInt64(number)) AS best
    FROM numbers_mt(1835008) GROUP BY k
)
SETTINGS log_comment = '06526 bytes';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06526 %' AND event_date >= yesterday()
ORDER BY log_comment;
