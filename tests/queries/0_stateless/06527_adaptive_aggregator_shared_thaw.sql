SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 0,
    adaptive_aggregator_freeze_threshold = 0, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- Each stream repeats the same 65,536 keys 32 times. Sharing absorbs most later misses, but the
-- repeated records already staged by at least one producer still justify growing its local table.
SELECT count(), min(c), max(c)
FROM
(
    SELECT number % 65536 AS k, count() AS c
    FROM (SELECT number FROM numbers(2097152) UNION ALL SELECT number FROM numbers(2097152, 2097152))
    GROUP BY k
)
SETTINGS log_comment = '06527 thaw count';

-- Without counts, sharing starts earlier and leaves too few repeated records to justify a thaw.
SELECT count(), sum(k)
FROM
(
    SELECT number % 65536 AS k
    FROM (SELECT number FROM numbers(2097152) UNION ALL SELECT number FROM numbers(2097152, 2097152))
    GROUP BY k
)
SETTINGS log_comment = '06527 thaw keys';

-- Each stream has 52 rows per key. With one value per key, the repeats pay for a local table.
-- With four values per key, the extra space for `uniqExact` keeps the table frozen.
SELECT count(), min(u), max(u)
FROM
(
    SELECT number % 65536 AS k, uniqExact(toUInt128(number % 65536)) AS u
    FROM (SELECT number FROM numbers(3407872) UNION ALL SELECT number FROM numbers(3407872, 3407872))
    GROUP BY k
)
SETTINGS log_comment = '06527 thaw single';

SELECT count(), min(u), max(u)
FROM
(
    SELECT number % 65536 AS k, uniqExact(toUInt128(number % 262144)) AS u
    FROM (SELECT number FROM numbers(3407872) UNION ALL SELECT number FROM numbers(3407872, 3407872))
    GROUP BY k
)
SETTINGS log_comment = '06527 thaw sets';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0,
    ProfileEvents['AdaptiveAggregationThaws'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06527 thaw %' AND event_date >= yesterday()
ORDER BY log_comment;
