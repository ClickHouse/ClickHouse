-- Each group of 64 rows visits 32 keys twice. The partition tails combine the nearby repeats.
-- The shared table sees the same keys again after a full cycle through the key range.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- A key-only tail can still match when the shared table removes its record.
SELECT count(), sum(k)
FROM
(
    SELECT toUInt32(number % 32 + 32 * (intDiv(number, 64) % 2048)) AS k
    FROM numbers_mt(3145728) GROUP BY k
)
SETTINGS log_comment = '06525 keys';

-- Later rows improve the ranks of the original keys and introduce a key outside the bitmap.
SELECT count(), max(k), sum(best)
FROM
(
    WITH number % 32 + 32 * (intDiv(number, 64) % 2048) AS key_in_range
    SELECT toUInt32(if(number >= 9437184 AND number % 65536 = 0, 4294967295, key_in_range)) AS k,
        max(if(number >= 9437184, 2, 0) + intDiv(number, 32) % 2) AS best
    FROM numbers_mt(10485760) GROUP BY k
)
SETTINGS log_comment = '06525 ranks';

-- A local record can carry two different winning rows. The shared table must preserve both
-- winners, count every row and keep the new argument of `uniqExact` in the last part of the input.
SELECT count(), min(c), max(c), sum(u), sum(toUInt64(lo)), sum(hi)
FROM
(
    SELECT toUInt32(number % 32 + 32 * (intDiv(number, 64) % 1024)) AS k,
        count() AS c, uniqExact(number >= 5242880) AS u,
        argMin(toUInt256(number), intHash64(number)) AS lo, argMax(number + 1, intHash64(number)) AS hi
    FROM numbers_mt(6291456) GROUP BY k
)
SETTINGS log_comment = '06525 mixed';

SYSTEM FLUSH LOGS query_log;

-- Both combiners must save records while every producer keeps its partition tails open.
SELECT log_comment, ProfileEvents['AdaptiveAggregationTailClosures'] = 0,
    ProfileEvents['AdaptiveAggregationCombinedRows'] > ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'],
    ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06525 %' AND event_date >= yesterday()
ORDER BY log_comment;
