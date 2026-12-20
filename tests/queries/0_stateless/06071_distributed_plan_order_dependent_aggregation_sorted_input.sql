-- make_distributed_plan runs an order-dependent aggregation over sorted input above the sorted gather,
-- which merges the sorted streams into one, and keeps the sort below it distributed.
-- https://github.com/ClickHouse/ClickHouse/issues/139465

SET enable_parallel_replicas = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET distributed_plan_default_shuffle_join_bucket_count = 3, distributed_plan_default_reader_bucket_count = 3;
SET distributed_plan_max_rows_to_broadcast = 1000000000;
SET distributed_plan_fallback_to_local_execution = 0;
SET max_block_size = 100, max_threads = 1;

SELECT '-- keeps the order';
SELECT groupArray(number) = range(1000), anyLast(number) FROM (SELECT number FROM numbers(1000) ORDER BY number);
SELECT k, any(v), anyLast(v), deltaSum(v)
FROM (SELECT toUInt8(number % 3) AS k, toUInt32(number) AS v FROM numbers(1000) ORDER BY number)
GROUP BY k ORDER BY k;
SELECT groupArray(number) = arrayReverse(range(1000)) FROM (SELECT number FROM numbers(1000) ORDER BY number DESC);
SELECT groupArray(number) = range(2, 500) FROM (SELECT number FROM numbers(1000) ORDER BY number LIMIT 500) WHERE number > 1;
SELECT groupArray(x) = range(500) FROM (SELECT DISTINCT number % 500 AS x FROM numbers(1000) ORDER BY x);
SELECT groupArray(number) = range(500) FROM (SELECT number FROM numbers(1000) ORDER BY number LIMIT 1 BY number % 500);
SELECT groupArray(number) = range(500, 1000) FROM (SELECT number FROM numbers(1000) ORDER BY number LIMIT -1 BY number % 500);
SELECT groupArray(number) = range(300, 600) FROM (SELECT number FROM numbers(1000) ORDER BY number LIMIT 300 AFTER number >= 300);
SELECT groupArray(x) = range(999) FROM (SELECT toUInt16(number * 2) AS x FROM numbers(500) ORDER BY x WITH FILL);
SELECT groupArray(number) = range(500)
FROM (SELECT number FROM numbers(1000) WHERE number IN (SELECT number FROM numbers(500)) ORDER BY number);
SELECT groupArray(x) = arrayFlatten(arrayMap(n -> [n, n], range(500)))
FROM (SELECT number FROM numbers(500) ORDER BY number) ARRAY JOIN [number, number] AS x;
SELECT sum(1 / (number + 1)) = (SELECT sum(1 / (number + 1)) FROM (SELECT number FROM numbers(1000) ORDER BY number) SETTINGS make_distributed_plan = 0)
FROM (SELECT number FROM numbers(1000) ORDER BY number);

SELECT '-- the aggregation is not split, the sort stays distributed';
SELECT countIf(explain ILIKE '%MergingAggregated%' OR explain ILIKE '%Aggregating (partial)%' OR explain ILIKE '%by hash%'),
    countIf(explain ILIKE '%GatherExchange (sorted%')
FROM (EXPLAIN SELECT groupArray(number), anyLast(number) FROM (SELECT number FROM numbers(1000) ORDER BY number))
SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT countIf(explain ILIKE '%MergingAggregated%' OR explain ILIKE '%Aggregating (partial)%' OR explain ILIKE '%by hash%'),
    countIf(explain ILIKE '%GatherExchange (sorted%')
FROM (EXPLAIN SELECT k, groupArray(v) FROM (SELECT number % 3 AS k, number AS v FROM numbers(1000) ORDER BY number) GROUP BY k)
SETTINGS distributed_plan_fallback_to_local_execution = 1;

SELECT '-- still split';
SELECT countIf(explain ILIKE '%MergingAggregated%' OR explain ILIKE '%Aggregating (partial)%' OR explain ILIKE '%by hash%') > 0
FROM (EXPLAIN SELECT sum(number) FROM (SELECT number FROM numbers(1000) ORDER BY number))
SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT countIf(explain ILIKE '%MergingAggregated%' OR explain ILIKE '%Aggregating (partial)%' OR explain ILIKE '%by hash%') > 0
FROM (EXPLAIN SELECT groupArray(number) FROM numbers(1000))
SETTINGS distributed_plan_fallback_to_local_execution = 1;
SELECT countIf(explain ILIKE '%MergingAggregated%' OR explain ILIKE '%Aggregating (partial)%' OR explain ILIKE '%by hash%') > 0
FROM (EXPLAIN SELECT groupArray(c) FROM (SELECT k, count() AS c FROM (SELECT number % 3 AS k FROM numbers(1000) ORDER BY number) GROUP BY k))
SETTINGS distributed_plan_fallback_to_local_execution = 1;
