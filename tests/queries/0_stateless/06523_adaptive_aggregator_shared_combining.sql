-- The same keys reach different producers, far enough apart that the partition tails miss them.
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768,
    enable_parallel_replicas = 0, compile_aggregate_expressions = 0,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1, adaptive_aggregator_disable_thaw = 1,
    adaptive_aggregator_freeze_threshold = 0, collect_hash_table_stats_during_aggregation = 0,
    optimize_aggregation_in_order = 0, group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    max_rows_to_group_by = 1000000, group_by_overflow_mode = 'throw';

-- The key alone identifies a record. The merge must still see every key, including zero.
SELECT count(), sum(k) FROM (SELECT toUInt32(number % 65536) AS k FROM numbers_mt(3145728) GROUP BY k)
SETTINGS log_comment = '06523 keys';

-- A spill limit makes it worthwhile to combine even short count records.
-- Each key occurs more times than a single count byte can hold.
SELECT count(), min(c), max(c), sum(c)
FROM (SELECT intHash64(number % 32768) AS k, count() AS c FROM numbers_mt(16777216) GROUP BY k)
SETTINGS max_bytes_before_external_group_by = 201326592, min_bytes_before_external_group_by = 1048576,
    use_aggregation_memory_tracker = 1, log_comment = '06523 count';

-- Different arguments of the same key must survive. The middle third has a new value of x on every
-- row, so the shared combiner should retire and then return when the arguments start repeating again.
-- Each key needs the rows at both ends of the ordering and the count of all three ranges.
SELECT count(), min(c), max(c), sum(u), sum(toUInt64(lo)), sum(hi)
FROM
(
    WITH if(number >= 4194304 AND number < 8388608, number + 65536, number % 65536) AS x
    SELECT number % 65536 AS k, count() AS c, uniqExact(x) AS u,
        argMin(toUInt256(number) + 1, intHash64(number)) AS lo, argMax(number + 1, intHash64(number)) AS hi
    FROM numbers_mt(12582912)
    GROUP BY k
)
SETTINGS log_comment = '06523 phases';

-- A wide key and a compared tuple can have the same routing hash and different bytes.
SELECT count(), sum(u), sum(best)
FROM
(
    SELECT toUInt128(number % 65536) AS k, uniqExact((toString(k), nullIf(number % 3, 0))) AS u,
        max(intHash64(number)) AS best
    FROM numbers_mt(6291456)
    GROUP BY k
)
SETTINGS log_comment = '06523 tuple';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['AdaptiveAggregationSharedCombinerSavedRecords'] > 0,
    log_comment = '06523 phases' AND ProfileEvents['AdaptiveAggregationSharedCombinerActivations'] >= 2
        AND ProfileEvents['AdaptiveAggregationSharedCombinerDeactivations'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06523 %' AND event_date >= yesterday()
ORDER BY log_comment;
