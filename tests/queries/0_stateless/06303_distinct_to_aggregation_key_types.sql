SET query_plan_convert_distinct_to_aggregation = 1;
SET force_distinct_to_aggregation = 0;
SET optimize_distinct_in_order = 0;
SET query_plan_remove_redundant_distinct = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 1;
SET max_bytes_before_external_distinct = 0;
SET max_bytes_ratio_before_external_distinct = 0;

-- Only the outer `count` aggregates by default. The set stores a 128-bit hash of each array.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT count() FROM (SELECT DISTINCT [number] FROM numbers(10)));

-- A packed composite key can use aggregation by default, including a floating-point column.
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT count() FROM (SELECT DISTINCT number, toFloat64(number) FROM numbers(10)));

-- Force mode allows aggregation for arrays and variable-width composite keys.
SET force_distinct_to_aggregation = 1;
SELECT countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT count() FROM (SELECT DISTINCT [number] FROM numbers(10)));
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT number, toString(number) FROM numbers(10));

-- Even in force mode, unbounded input must keep streaming.
SELECT countIf(explain LIKE '%AggregatingTransform%') > 0
FROM (EXPLAIN PIPELINE SELECT DISTINCT [number] FROM system.numbers);
