-- Each key occurs twice in a row and then repeats after 65,536 pairs. The local combiner can
-- combine the pairs, while the shared table can recognize keys from different passes.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_combine_rows = 0,
    adaptive_aggregator_freeze_threshold = 0, collect_hash_table_stats_during_aggregation = 0,
    optimize_aggregation_in_order = 0, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- Key-only grouping can share keys even when combining aggregate arguments is disabled.
SELECT count(), sum(k)
FROM (SELECT toUInt32(intDiv(number, 2) % 65536) AS k FROM numbers_mt(3145728) GROUP BY k)
SETTINGS log_comment = '06581 shared';

-- A count needs every occurrence, including the rows that did not improve the minimum.
SELECT count(), min(c), max(c), sum(best)
FROM
(
    SELECT toUInt32(intDiv(number, 2) % 65536) AS k, count() AS c, min(number) AS best
    FROM numbers_mt(3145728) GROUP BY k
)
SETTINGS adaptive_aggregator_combine_rows = 1, log_comment = '06581 local count';

SET adaptive_aggregator_combine_rows_across_threads = 0;

-- With sharing off, the local combiner can still keep the smaller value in each pair.
SELECT count(), sum(best)
FROM (SELECT toUInt32(intDiv(number, 2) % 65536) AS k, min(number) AS best FROM numbers_mt(3145728) GROUP BY k)
SETTINGS adaptive_aggregator_combine_rows = 1, log_comment = '06581 local min';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment,
    ProfileEvents['AdaptiveAggregationCombinedRows'] > ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] AS local,
    ProfileEvents['AdaptiveAggregationSharedCombinerActivations'] > 0 AS activated,
    ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0 AS shared
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06581 %' AND event_date >= yesterday()
ORDER BY log_comment;
