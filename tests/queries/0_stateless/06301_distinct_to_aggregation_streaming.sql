SET query_plan_convert_distinct_to_aggregation = 1;
SET query_plan_remove_redundant_distinct = 0;
SET optimize_distinct_in_order = 0;
SET optimize_aggregation_in_order = 0;
SET max_threads = 1;
SET enable_parallel_replicas = 0;

-- With no blocking consumer, the first distinct rows can be returned immediately.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT DISTINCT number % 10 AS k FROM numbers(100));

-- A filter between the deduplication and a hash aggregation does not change the requirement.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k % 3, sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100))
      WHERE k > 0 GROUP BY k % 3);
SELECT k % 3, sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)) WHERE k > 0 GROUP BY k % 3 ORDER BY k % 3;

-- Even a blocking consumer cannot make an unbounded input safe for aggregation.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT sum(k) FROM (SELECT DISTINCT number AS k FROM system.numbers));

-- The full sort waits for the input. A limit before that sort still needs the first keys.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)) ORDER BY k + 1);
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100) LIMIT 3) ORDER BY k + 1);

-- A limit above the aggregation cannot stop the input early. A sort by a constant can return rows immediately.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k % 3, sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100))
      GROUP BY k % 3 LIMIT 2);
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k FROM (SELECT DISTINCT number % 10 AS k, 'x' AS c FROM numbers(100)) ORDER BY c);

-- A hash join builds only one input. The probe side can still stream.
-- Keep join ordering enabled so the planner applies `query_plan_join_swap_table`.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT l.number FROM numbers(10) AS l
      INNER JOIN (SELECT DISTINCT number % 10 AS k FROM numbers(100)) AS r ON l.number = r.k);
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT l.k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)) AS l
      INNER JOIN numbers(10) AS r ON l.k = r.number);
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT l.k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)) AS l
      INNER JOIN numbers(10) AS r ON l.k = r.number SETTINGS query_plan_join_swap_table = 'true');

-- A size limit with `break` consumes only the first keys.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k % 3, sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100))
      GROUP BY k % 3 SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'break');
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100))
      ORDER BY k + 1 SETTINGS max_rows_to_sort = 1, sort_overflow_mode = 'break');
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT l.number FROM numbers(10) AS l
      INNER JOIN (SELECT DISTINCT number % 10 AS k FROM numbers(100)) AS r ON l.number = r.k
      SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break');

-- `PASTE JOIN` pairs the first three rows by position, even when the result is aggregated.
SELECT sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)) PASTE JOIN numbers(3);
SELECT sum(k) FROM numbers(3) PASTE JOIN (SELECT DISTINCT number % 10 AS k FROM numbers(100))
SETTINGS force_distinct_to_aggregation = 1;

-- A constant `DISTINCT` and an `INTERSECT` with an empty right side stop after the first chunk.
-- Reading the entire left input would exceed the key limit.
SELECT count() FROM (SELECT DISTINCT 1 FROM (SELECT DISTINCT number % 100 AS k FROM numbers(1000)))
SETTINGS max_block_size = 1, max_rows_in_distinct = 64;
SELECT count() FROM (SELECT DISTINCT number FROM numbers(100) INTERSECT ALL SELECT number FROM numbers(0))
SETTINGS max_block_size = 1, max_rows_in_distinct = 64, rewrite_intersect_except_distinct_to_join = 0;

-- A subquery can set its own spill threshold or force aggregation on a streaming path.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)
      SETTINGS max_bytes_before_external_distinct = 1));
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT sum(k) FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)
      SETTINGS max_bytes_ratio_before_external_distinct = 0.1));
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT k FROM (SELECT DISTINCT number % 10 AS k FROM numbers(100)
      SETTINGS force_distinct_to_aggregation = 1));

-- A streaming query returns its first row before encountering the 65th key. Forced aggregation
-- reaches the key limit on bounded input, but an unbounded source still returns its first row.
SELECT DISTINCT number % 100 AS k FROM numbers(1000)
SETTINGS max_block_size = 1, max_result_rows = 1, result_overflow_mode = 'break', max_rows_in_distinct = 64;
SET force_distinct_to_aggregation = 1;
SELECT DISTINCT number % 100 AS k FROM numbers(1000)
SETTINGS max_block_size = 1, max_result_rows = 1, result_overflow_mode = 'break', max_rows_in_distinct = 64; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT DISTINCT number % 100 AS k FROM system.numbers
SETTINGS max_block_size = 1, max_result_rows = 1, result_overflow_mode = 'break', max_rows_in_distinct = 64;

-- A spill threshold also permits forced aggregation on a bounded streaming path.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT DISTINCT number % 10 AS k FROM numbers(100) SETTINGS max_bytes_before_external_distinct = 1);

-- An inner limit can wait forever for more rows. One unbounded arm makes the whole union unbounded.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT DISTINCT x FROM (SELECT x FROM generateRandom('x UInt8', 1) LIMIT 1000));
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT DISTINCT number FROM (SELECT number FROM numbers(10) UNION ALL SELECT number FROM system.numbers));
