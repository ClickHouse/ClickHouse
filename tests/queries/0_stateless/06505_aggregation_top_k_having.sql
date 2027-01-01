SET max_threads = 1, max_block_size = 256, max_rows_to_group_by = 0, compile_aggregate_expressions = 0,
    optimize_aggregation_in_order = 0, group_by_two_level_threshold = 1000000, group_by_two_level_threshold_bytes = 0,
    query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1,
    query_plan_aggregation_having_prefilter = 0, exact_rows_before_limit = 0, log_queries = 1,
    enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 64,
    adaptive_aggregator_freeze_threshold_bytes = 0, collect_hash_table_stats_during_aggregation = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0;

-- The limit exceeds the number of groups. Only the `HAVING` bound can prune records.
SELECT least(number, toUInt64(2046)) AS k, count() AS c FROM numbers(2048)
GROUP BY k HAVING c > 1 ORDER BY c DESC LIMIT 4096 SETTINGS log_comment = 'top_k_having/count';

SELECT min(toNullable(-toInt64(number))) AS m FROM numbers(2048)
GROUP BY toUInt64(number % 4096) HAVING -2047 >= m ORDER BY m LIMIT 4096 SETTINGS log_comment = 'top_k_having/min';

SELECT sumIf(toInt32(number), number % 2) AS s FROM numbers(2048)
GROUP BY number HAVING s >= 2047 ORDER BY s DESC LIMIT 4096 SETTINGS log_comment = 'top_k_having/sum';

-- The first pair contains NULL and 1024, so only the mean of 1 and 1025 meets the inclusive bound.
SELECT avg(nullIf(number, 0)) AS a FROM numbers(2048)
GROUP BY toUInt64(number % 1024) HAVING a <= 513 ORDER BY a LIMIT 4096 SETTINGS log_comment = 'top_k_having/avg_asc';

-- Adding 200 copies of 0.1 rounds the mean above the bound even though every input is below it.
WITH if(number >= 1024, 0.1, 0.) AS v
SELECT least(number, toUInt64(1024)) AS k FROM numbers(1224)
GROUP BY k HAVING avg(v) > 0.10000000000000002 ORDER BY avg(v) DESC LIMIT 4096 SETTINGS log_comment = 'top_k_having/avg_desc';

-- A ceiling of one is the best possible count, but the merge must still find two such groups.
SELECT count() AS c FROM numbers(2048) GROUP BY number HAVING c <= 1 ORDER BY c LIMIT 2;

SET enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, max_bytes_before_external_group_by = 10737418240;

-- The threshold merge can rule out every group without merging a single candidate.
SELECT count() AS c, sum(number) FROM numbers(4096)
GROUP BY number HAVING 1 < c ORDER BY c DESC LIMIT 1 SETTINGS log_comment = 'top_k_having/threshold';

-- An extremum equal to a strict bound cannot qualify even when every group ties.
SELECT max(number % 2) AS m FROM numbers(4096)
GROUP BY toUInt64(number % 8192) HAVING m > 1 ORDER BY m DESC LIMIT 1 SETTINGS log_comment = 'top_k_having/extremum';

-- The result comparison includes the boundary and excludes NULL even in a bucket with room left.
SELECT avg(nullIf(number, 0)) AS a FROM numbers(4096)
GROUP BY toUInt64(number % 8192) HAVING a <= 2 ORDER BY a LIMIT 3 SETTINGS log_comment = 'top_k_having/result';

SYSTEM FLUSH LOGS query_log;
SELECT splitByChar('/', log_comment)[2], ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AggregationThresholdTopKPrunedCells'] > 0 AND ProfileEvents['AggregationThresholdTopKMergedGroups'] = 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND startsWith(log_comment, 'top_k_having/')
ORDER BY log_comment;

-- A decimal rank can use an integer bound without rescaling the rank.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT sum(toDecimal64(number, 2)) AS s FROM numbers(10) GROUP BY number HAVING s > 1 ORDER BY s DESC LIMIT 1
) WHERE explain LIKE '%Top-K HAVING bound%';

-- The comparison accepts a longer `FixedString` than the rank column can store.
SELECT max(toFixedString(toString(number), 1)) AS m FROM numbers(10)
GROUP BY number % 2 HAVING m > toFixedString('3x', 2) ORDER BY m DESC LIMIT 1;

-- A better-ranked group may fail either filter, so limiting the groups before filtering is unsafe.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() AS c FROM numbers(10) GROUP BY number HAVING c < 3 ORDER BY c DESC LIMIT 1
) WHERE explain LIKE '%Bucket top-K%';
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() AS c FROM numbers(10) GROUP BY number HAVING c > 1 AND sum(number) > 0 ORDER BY c DESC LIMIT 1
) WHERE explain LIKE '%Bucket top-K%';

-- A NULL would occupy a place in the top before the filter rejects it.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT avg(nullIf(number, 0)) AS a FROM numbers(10) GROUP BY number HAVING a < 3 ORDER BY a NULLS FIRST LIMIT 1
) WHERE explain LIKE '%Bucket top-K%';
