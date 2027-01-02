SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- Each block visits different keys. An odd stride permutes all 65536 keys and puts
-- consecutive updates on different cache lines.
SELECT count(), min(c), max(c), sum(c)
FROM
(
    SELECT toUInt32(number * 40503 % 65536) AS k, count() AS c
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06580 counts';

-- Counts and winning rows must survive combining separately in each group, even
-- when the range ends at the largest `UInt64`.
SELECT count(), min(c), max(c), sum(first)
FROM
(
    SELECT bitNot(toUInt64(number * 40503 % 65536)) AS k, count() AS c, min(number) AS first
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06580 mixed';

-- The same counts in key order update nearby slots.
SELECT count(), min(c), max(c), sum(c)
FROM
(
    SELECT toUInt32(number % 65536) AS k, count() AS c
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06580 ordered';

-- Scattered lookups alone do not justify splitting. A repeat needs no write for
-- a key alone and rarely improves the minimum.
SELECT count(), sum(k)
FROM
(
    SELECT toUInt32(number * 40503 % 65536) AS k
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06580 keys';

SELECT count(), sum(first)
FROM
(
    SELECT toUInt32(number * 40503 % 65536) AS k, min(number) AS first
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06580 ranks';

-- Each stream visits a disjoint key range in order of increasing time. Three of
-- every five visits to a key improve the rank. Equal ranks give the same value.
SELECT count(), sum(best)
FROM
(
    WITH intDiv(intDiv(number, 16384) * 3, 5) AS t
    SELECT toUInt32(lane * 16384 + number * 40503 % 16384) AS k, argMax(toUInt256(t + 1), t) AS best
    FROM
    (
        SELECT 0 AS lane, number FROM numbers(524288)
        UNION ALL SELECT 1 AS lane, number FROM numbers(524288)
        UNION ALL SELECT 2 AS lane, number FROM numbers(524288)
        UNION ALL SELECT 3 AS lane, number FROM numbers(524288)
    )
    GROUP BY k
)
SETTINGS log_comment = '06580 improvements';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0,
    ProfileEvents['AdaptiveAggregationSharedCombinerPartitionedActivations'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06580 %' AND event_date >= yesterday()
ORDER BY log_comment;
