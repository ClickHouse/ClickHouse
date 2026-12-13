-- `CountDistinctPass` must not move a correlated column of an outer query into the new subquery.

SET enable_analyzer = 1;
SET allow_experimental_correlated_subqueries = 1;
SET count_distinct_optimization = 1;

SELECT (SELECT uniqExact(t.x) FROM numbers(3)) FROM (SELECT 7 AS x) AS t;
SELECT (SELECT count(DISTINCT t.x) FROM numbers(3)) FROM (SELECT 7 AS x) AS t;
SELECT (SELECT uniqExact(t.x) FROM numbers(3) AS n) FROM (SELECT 7 AS x) AS t;

-- The rewrite still applies to a local column.
SELECT uniqExact(number) FROM numbers(3);
SELECT count() FROM (EXPLAIN QUERY TREE SELECT uniqExact(number) FROM numbers(3)) WHERE explain LIKE '%function_name: count,%';
SELECT (SELECT uniqExact(number) FROM numbers(3)) FROM (SELECT 7 AS x) AS t;
