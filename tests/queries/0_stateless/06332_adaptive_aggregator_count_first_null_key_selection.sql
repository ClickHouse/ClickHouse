-- The count-first merge unit of the adaptive aggregator (`enable_adaptive_aggregator`) under the bucket
-- top-K plan optimization (`query_plan_aggregation_bucket_top_k`, see
-- docs/reference/settings/session-settings/query-plan.mdx: it keeps only each bucket's best `n` groups
-- and "the result is exact"). A unit of `GROUP BY ... ORDER BY count() LIMIT n` whose query has another
-- aggregate counts its groups first and builds that aggregate's states only for its best groups by the
-- count. The method of a single `Nullable` key keeps the NULL group in a slot outside the cells, so no
-- count bin bounds it and the selection of the unit ranks it apart from the counted groups
-- (`Aggregator::selectCountFirstBestGroups`). Both answers below must be the exact ones.

SET enable_adaptive_aggregator = 1,
    adaptive_aggregator_freeze_threshold = 128,
    adaptive_aggregator_freeze_threshold_bytes = 0,
    adaptive_aggregator_disable_thaw = 1,
    query_plan_enable_optimizations = 1,
    query_plan_aggregation_bucket_top_k = 1,
    collect_hash_table_stats_during_aggregation = 0,
    group_by_two_level_threshold = 100000,
    group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0,
    optimize_aggregation_in_order = 0,
    optimize_injective_functions_in_group_by = 0,
    compile_aggregate_expressions = 0,
    max_threads = 4,
    max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8192;

-- Descending: the NULL group holds 1000 rows and every other group 5, so the NULL group is the single
-- largest one, and the counted groups all reach the shared threshold, which the equal counts leave at 5.
-- A unit therefore offers a full top of two counted groups, and its selection keeps the NULL group in
-- place of the smaller of the two. The answer is the count of the NULL group, then the count that every
-- other group has.
SELECT 'descending', k IS NULL, c, u
FROM
(
    SELECT k, count() AS c, uniqExact(number) AS u
    FROM
    (
        SELECT NULL AS k, number FROM numbers(1000)
        UNION ALL
        SELECT number % 65536 AS k, number FROM numbers_mt(327680)
    )
    GROUP BY k
    ORDER BY c DESC
    LIMIT 2
)
ORDER BY c DESC;

-- Ascending: the NULL group holds one row, the group of every 64th key five rows and every other group
-- six, so the NULL group is the single smallest one. A unit selects the smallest counts with a heap of
-- two, which the five-row groups displace the six-row ones from, and the NULL group joins that heap
-- below all of them. The added rows repeat numbers that a key already holds, so `uniqExact` stays 5 for
-- every key while the count tells the groups apart.
SELECT 'ascending', k IS NULL, c, u
FROM
(
    SELECT k, count() AS c, uniqExact(number) AS u
    FROM
    (
        SELECT NULL AS k, number FROM numbers(1)
        UNION ALL
        SELECT number % 65536 AS k, number FROM numbers_mt(327680)
        UNION ALL
        SELECT number % 65536 AS k, number FROM numbers_mt(65536) WHERE number % 64 != 0
    )
    GROUP BY k
    ORDER BY c ASC
    LIMIT 2
)
ORDER BY c ASC;
