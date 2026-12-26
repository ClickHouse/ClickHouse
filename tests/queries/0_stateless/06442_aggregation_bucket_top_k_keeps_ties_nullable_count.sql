-- `count` of a `Nullable` argument is `AggregateFunctionCountNotNullUnary`, which `Aggregator` ranks by its finalized
-- result. The bucket top-K that keeps the ties (`ORDER BY count(x) DESC, key LIMIT n`) supports only the ranking by
-- the count state, so it must not be used for it. It was, and the selection destroyed the states that it then converted.

SET query_plan_enable_optimizations = 1, query_plan_aggregation_bucket_top_k = 1;
SET enable_adaptive_aggregator = 0, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 0;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0;

SELECT number % 100000 AS k, count(nullIf(number % 7, 0)) AS c
FROM numbers_mt(1000000)
GROUP BY k
ORDER BY c DESC, k
LIMIT 10;

SELECT count() FROM (EXPLAIN actions = 1
    SELECT number % 100000 AS k, count(nullIf(number % 7, 0)) AS c
    FROM numbers_mt(1000000)
    GROUP BY k
    ORDER BY c DESC, k
    LIMIT 10)
WHERE explain LIKE '%keeps ties%';

SET enable_adaptive_aggregator = 1;

SELECT number % 100000 AS k, count(nullIf(number % 7, 0)) AS c
FROM numbers_mt(1000000)
GROUP BY k
ORDER BY c DESC, k
LIMIT 10;
