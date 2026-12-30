-- Force the local tables to freeze before the repeating keys arrive on several streams.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- A dense range at the end of `UInt64` fits in a bitmap. A later zero must survive as a separate key.
SELECT count(), min(k), max(k)
FROM
(
    SELECT if(number >= 2097152 AND number % 65536 = 0, 0, bitNot(toUInt64(number % 65536))) AS k
    FROM numbers_mt(2359296) GROUP BY k
)
SETTINGS log_comment = '06524 bitmap';

-- A late zero differs from the smallest initial key only in bit 56. The other counts exceed one byte.
SELECT count(), min(c), max(c), sum(c), sumIf(c, k IN (0, 72057594037927936))
FROM
(
    SELECT if(number >= 9437184 AND number % 16384 = 0, 0, 72057594037927936 + (number % 16384) * 65537) AS k,
           count() AS c
    FROM numbers_mt(12582912) GROUP BY k
)
SETTINGS max_bytes_before_external_group_by = 201326592, min_bytes_before_external_group_by = 1048576,
    use_aggregation_memory_tracker = 1, log_comment = '06524 counts';

-- Each pair of wide keys differs only in the high 64 bits.
SELECT count(), sum(toUInt64(k))
FROM
(
    SELECT bitShiftLeft(toUInt256(number % 2), 192) + intDiv(number % 65536, 2) AS k
    FROM numbers_mt(2359296) GROUP BY k
)
SETTINGS log_comment = '06524 wide';

-- An occasional adjacent pair must add both rows to the counter of a dense key.
SELECT count(), min(c), max(c), sum(c)
FROM
(
    SELECT toUInt32(if(number % 8 = 0, number + 1, number) % 32768) AS k, count() AS c
    FROM numbers_mt(12582912) GROUP BY k
)
SETTINGS max_bytes_before_external_group_by = 167772160, min_bytes_before_external_group_by = 1048576,
    use_aggregation_memory_tracker = 1, log_comment = '06524 runs';

-- Each wide key needs the full count and both extremes of the ordering column.
SELECT count(), min(c), max(c), sum(hi - lo)
FROM
(
    SELECT toUInt128(number % 65536) AS k, count() AS c, min(intHash64(number)) AS lo, max(intHash64(number)) AS hi
    FROM numbers_mt(8388608) GROUP BY k
)
SETTINGS max_bytes_before_external_group_by = 402653184, min_bytes_before_external_group_by = 1048576,
    use_aggregation_memory_tracker = 1, log_comment = '06524 ranks';

-- A sparse range needs exact word comparisons even though the number of keys would fit in a bitmap.
SELECT count(), sum(k)
FROM
(
    SELECT toUInt32((number % 65536) * 65537) AS k
    FROM numbers_mt(2097152) GROUP BY k
)
SETTINGS log_comment = '06524 sparse';

SYSTEM FLUSH LOGS query_log;

-- In the runs query, the second row of each pair combines locally. Only the remaining records
-- can count as savings from the shared table.
SELECT log_comment, ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0,
    ProfileEvents['AdaptiveAggregationDirectlyStagedBlocks'] > 0,
    log_comment = '06524 runs'
        AND ProfileEvents['AdaptiveAggregationCombinedRows'] > ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06524 %' AND event_date >= yesterday()
ORDER BY log_comment;
