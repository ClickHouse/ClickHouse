-- A conjunct pushed below GROUP BY, DISTINCT or LIMIT BY must not shrink the block that a function
-- depending on its block, like `blockSize`, sees in a conjunct that stays above.
-- https://github.com/ClickHouse/ClickHouse/issues/136915

SET max_threads = 1, max_block_size = 100, enable_parallel_replicas = 0;
SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET query_plan_filter_push_down = 1, query_plan_filter_push_down_below_limit_by = 1;

SELECT 'GROUP BY';
SELECT k, count() FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k HAVING blockSize() > 1 AND k = 0;
SELECT k, count() FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k HAVING blockSize() > 1 AND k = 0 AND count() > 0;
-- another function that reads its block
SELECT k, count() FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k HAVING blockSerializedSize(k) > 8 AND k = 0;
-- a WHERE over the aggregation, with the block-dependent function next to an aggregate
SELECT * FROM (SELECT k, count() AS c FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k) WHERE blockSize() + c > 11 AND k = 0;
-- the same through WITH TOTALS, the totals row is not filtered
SELECT * FROM (SELECT k, count() AS c FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k WITH TOTALS) WHERE blockSize() + c > 11 AND k = 0;

-- A grouping-key predicate must also preserve the block seen by aggregate arguments.
SELECT number + 1 AS k, sum(blockSize()) FROM numbers(5) GROUP BY k HAVING k = 3;
SELECT number + 1 AS k, sum(intDiv(10, blockSize() - 1)) FROM numbers(5) GROUP BY k HAVING k = 3;

SELECT 'DISTINCT';
SELECT * FROM (SELECT DISTINCT k FROM (SELECT number % 10 AS k FROM numbers(100))) WHERE blockSize() > 1 AND k = 0;

SELECT 'LIMIT BY';
SELECT * FROM (SELECT k FROM (SELECT number % 10 AS k FROM numbers(100)) LIMIT 1 BY k) WHERE blockSize() > 1 AND k = 0;

SELECT 'deterministic filter is still pushed';
SELECT arrayStringConcat(arrayFilter(x -> x IN ('Filter', 'Aggregating'), arrayMap(y -> extract(y, '([A-Za-z]+)'), groupArray(explain))), ' ')
FROM (EXPLAIN SELECT k, count() FROM (SELECT number % 10 AS k FROM numbers(100)) GROUP BY k HAVING k = 0);
