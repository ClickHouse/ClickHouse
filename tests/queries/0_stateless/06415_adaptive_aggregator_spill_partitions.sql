-- At two threads the 8 MiB threshold allows two partitions per bucket. More than 256 temporary
-- files confirm that writes reached both partitions of at least one bucket.
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 0;
SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET max_bytes_before_external_group_by = 8388608, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0, enable_parallel_replicas = 0;

-- A single-level table spills through its index. The states for `NULL` and 1 exceed 1 MiB and stream
-- directly. The state for 2 fits in 1 MiB, but its record needs a block of its own after padding.
WITH (x, n) -> concat(toString(n), toString(ifNull(x, 0)),
    repeat('ab', multiIf(isNull(x) OR x = 1, 600000, x = 2, 524272, 512))) AS payload
SELECT count(), countIf(c != 4 OR v != payload(k, 3))
FROM
(
    SELECT nullIf(toUInt64(number % 8192), 0) AS k, count() AS c, max(payload(k, intDiv(number, 8192))) AS v
    FROM numbers_mt(32768) GROUP BY k
)
SETTINGS adaptive_aggregator_freeze_threshold = 1000000, group_by_two_level_threshold = 1000000,
    group_by_two_level_threshold_bytes = 1000000000, log_comment = '06415 indexed';

-- Repeated keys thaw the table. Each two-level bucket then feeds both partitions in a single walk.
SELECT count(), countIf(arraySort(a) != range(k, 1048576, 8192))
FROM
(
    SELECT toUInt64(number % 8192) AS k, groupArray(number) AS a
    FROM numbers_mt(1048576) GROUP BY k
)
SETTINGS max_block_size = 1024, adaptive_aggregator_freeze_threshold = 256, group_by_two_level_threshold = 1,
    group_by_two_level_threshold_bytes = 1, log_comment = '06415 two-level';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, min(ProfileEvents['AdaptiveAggregationTableSpills']) > 0,
    min(ProfileEvents['ExternalProcessingFilesTotal']) > 256,
    min(if(log_comment = '06415 indexed',
        ProfileEvents['AggregationIndexedTables'] >= ProfileEvents['AdaptiveAggregationTableSpills'],
        ProfileEvents['AggregationConvertedToTwoLevel'] > 0))
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '06415 %'
GROUP BY log_comment ORDER BY log_comment;
