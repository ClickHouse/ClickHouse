SET max_threads = 1, max_block_size = 256, compile_aggregate_expressions = 0,
    max_rows_to_group_by = 10000, group_by_overflow_mode = 'throw',
    optimize_aggregation_in_order = 0, group_by_two_level_threshold = 1000000, group_by_two_level_threshold_bytes = 0,
    query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1,
    query_plan_aggregation_having_prefilter = 0, exact_rows_before_limit = 0, log_queries = 1,
    enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 64,
    adaptive_aggregator_freeze_threshold_bytes = 0, collect_hash_table_stats_during_aggregation = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;

-- A count of one cannot settle this order. The last keys win even though every group ties.
SELECT number AS k, count() AS c FROM numbers(2048)
GROUP BY k ORDER BY c, k DESC LIMIT 2 OFFSET 3 SETTINGS log_comment = 'top_k_ties/ascending';

-- The count-first merge also needs the tied groups' other states and the separate NULL key.
SELECT nullIf(number, 0) AS k, count() AS c, uniqExact(if(number % 12 = 0, j, 0)) AS u
FROM (SELECT number, arrayJoin(range(1 + (number % 4 = 0))) AS j FROM numbers(2048))
GROUP BY k ORDER BY c DESC, u DESC, k DESC NULLS FIRST LIMIT 3 SETTINGS log_comment = 'top_k_ties/count_first';

-- The inclusive bound admits every zero mean. The offset counts toward the cutoff.
SELECT number AS k, avg(toNullable(number % 4)) AS a FROM numbers(2048)
GROUP BY k HAVING a <= 0 ORDER BY a, k DESC LIMIT 2 OFFSET 1 SETTINGS log_comment = 'top_k_ties/avg';

-- The count-first merge builds 2048 groups. Only the last key passes `HAVING`, but the limit
-- applies to the groups the merge built before it selected the winners.
SELECT toUInt64(number % 2048) AS k, count() AS c, sum(number) AS s FROM numbers(4095)
GROUP BY k HAVING c <= 1 ORDER BY c, s DESC, k LIMIT 1
SETTINGS max_rows_to_group_by = 2047; -- { serverError TOO_MANY_ROWS }

SET enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 10737418240;

-- Selection by result must keep the equal range through compaction, even with a one-row limit.
SELECT number AS k, sum(toInt64(number % 8)) AS s, uniqExact(number) AS u FROM numbers(4096)
GROUP BY k ORDER BY s DESC, k DESC LIMIT 1 SETTINGS log_comment = 'top_k_ties/result';

-- Both threshold bounds can equal the last qualifying value while unseen groups still tie it.
SELECT number AS k, sum(number % 32) AS s FROM numbers(8192)
GROUP BY k HAVING s >= 31 ORDER BY s DESC, k DESC LIMIT 1 SETTINGS log_comment = 'top_k_ties/additive';

SELECT toUInt64(number % 8192) AS k, min(number % 8) AS m FROM numbers(4096)
GROUP BY k ORDER BY m, k DESC LIMIT 1 SETTINGS log_comment = 'top_k_ties/extremum';

SYSTEM FLUSH LOGS query_log;
SELECT splitByChar('/', log_comment)[2], ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AdaptiveAggregationCountFirstUnits'] > 0, ProfileEvents['AggregationBucketTopKConversions'] > 0,
    ProfileEvents['AggregationThresholdTopKPrunedCells'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND startsWith(log_comment, 'top_k_ties/')
ORDER BY log_comment;

-- Filling a later sort column or requesting ties on the full order prevents selection.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT number AS k, count() AS c FROM numbers(10) GROUP BY k ORDER BY c DESC, k WITH FILL LIMIT 2
) WHERE explain LIKE '%Bucket top-K%';
SELECT count() FROM (EXPLAIN actions = 1
    SELECT number AS k, count() AS c FROM numbers(10) GROUP BY k ORDER BY c DESC, k LIMIT 2 WITH TIES
) WHERE explain LIKE '%Bucket top-K%';
