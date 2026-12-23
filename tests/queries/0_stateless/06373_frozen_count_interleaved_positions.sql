-- The sort keeps long strings replicated and interleaves the copies of each pair of rows
-- as [0, 1, 0, 1, 0, 1, 0, 1]. Comparing consecutive positions misses every repeat.
SET max_threads = 1, max_block_size = 8192, enable_parallel_replicas = 0;
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0, query_plan_top_k_through_array_join = 0;
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 16, adaptive_aggregator_disable_thaw = 1;
SET optimize_aggregation_in_order = 0, collect_hash_table_stats_during_aggregation = 0;
SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- The first 1024 positions fill the local table. After it freezes, 512 keys miss and 512 hit.
SELECT count(), sum(c), countIf(c != if(toUInt64(substring(k, 1026)) < 512, 8, 4))
FROM
(
    SELECT k, count() AS c
    FROM
    (
        SELECT k
        FROM (SELECT concat(repeat('x', 1025), toString(number % 1536)) AS k, number AS n FROM numbers(2048))
        ARRAY JOIN range(4) AS a
        ORDER BY intDiv(n, 2), a, n
        LIMIT 8192
    )
    GROUP BY k
)
SETTINGS log_comment = '06373_interleaved';

SYSTEM FLUSH LOGS query_log;

-- Three lookups per position are saved across both halves of the block.
SELECT
    ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] = 6144 AS skipped,
    ProfileEvents['AdaptiveAggregationStagedRecords'] > 0 AS staged
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND is_initial_query AND log_comment = '06373_interleaved';
