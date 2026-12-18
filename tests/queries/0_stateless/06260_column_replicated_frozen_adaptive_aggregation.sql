-- Each key occurs in four source rows. Each row is copied four times.
-- After freezing, the aggregator can skip repeated lookups for all three queries.
-- Only `groupArray` needs every copy of the string argument.
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0;
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 16, adaptive_aggregator_disable_thaw = 1;
SET max_threads = 1, max_block_size = 512, enable_parallel_replicas = 0;
SET collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT count(), sum(cityHash64(k))
FROM (SELECT k FROM (SELECT toString(number % 2048) AS k FROM numbers(8192)) ARRAY JOIN range(4) AS a GROUP BY k)
SETTINGS log_comment = '06260_keys';

SELECT count(), sum(cityHash64(k, mn, mx))
FROM
(
    SELECT k, min(v) AS mn, max(v) AS mx
    FROM (SELECT toString(number % 2048) AS k, toString(number) AS v FROM numbers(8192))
    ARRAY JOIN range(4) AS a
    GROUP BY k
)
SETTINGS log_comment = '06260_ignore_repeats';

SELECT count(), sum(c), sum(cityHash64(k, arraySort(g)))
FROM
(
    SELECT k, count() AS c, groupArray(v) AS g
    FROM (SELECT toString(number % 2048) AS k, toString(number) AS v FROM numbers(8192))
    ARRAY JOIN range(4) AS a
    GROUP BY k
)
SETTINGS log_comment = '06260_arguments';

-- Each group joins to positions [0, 0, 2, 2]. Position 1 has the largest timestamp
-- but no match, so `argMax` must pick position 2 when combining rows.
DROP TABLE IF EXISTS lhs;
CREATE TABLE lhs (j UInt64, k UInt64, s String, ts UInt64) ENGINE = Memory;
INSERT INTO lhs SELECT number % 2, intDiv(number, 4), toString(number), if(number % 4 = 1, 4, number % 4) FROM numbers(16384);

SELECT count(), sum(c), countIf(toUInt64(winner) != 4 * k + 2)
FROM
(
    SELECT k, count() AS c, argMax(s, ts) AS winner
    FROM (SELECT k, s, ts FROM lhs INNER ALL JOIN values('j UInt64', 0, 0) USING (j) LIMIT 16384)
    GROUP BY k
)
SETTINGS max_block_size = 8192, max_joined_block_size_rows = 16384, adaptive_aggregator_combine_arg_min_max = 1,
    join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 1, enable_join_runtime_filters = 0,
    query_plan_min_columns_for_join_lazy_indexing = 1, query_plan_max_limit_for_join_lazy_indexing = 0, log_comment = '06260_arg_max';

DROP TABLE lhs;

-- More than half of the joined rows must skip the lookup. The learning phase alone cannot account for them.
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] > 16384 AS skipped,
    ProfileEvents['AdaptiveAggregationStagedRecords'] > 0 AS staged
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND is_initial_query
    AND log_comment IN ('06260_keys', '06260_ignore_repeats', '06260_arguments')
ORDER BY log_comment;

SELECT ProfileEvents['AdaptiveAggregationCombinedRows'] > 0, ProfileEvents['ReplicatedColumnsRepeatedRowsSkipped'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06260_arg_max';
