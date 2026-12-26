-- A scalar subquery kept as `__getScalar` (LowCardinality, Array, Tuple result) on the left of `IN` with a literal list.

SET enable_analyzer = 1;

SELECT (SELECT toLowCardinality('a')) IN ('a', 'b');
SELECT (SELECT toLowCardinality('c')) IN ('a', 'b');
SELECT (SELECT toLowCardinality('a')) NOT IN ('a', 'b');
SELECT (SELECT toLowCardinality('a')) IN 'a';
SELECT (SELECT toLowCardinality(toNullable('a'))) IN ('a', 'b');
SELECT (SELECT [1]) IN ([1], [2]);
SELECT (SELECT 1, 2) IN ((1, 2), (3, 4));
SELECT (SELECT 1, 2) IN ((3, 4), (5, 6));
SELECT number FROM numbers(3) WHERE (SELECT toLowCardinality('a')) IN ('a', 'b') ORDER BY number;

SELECT (SELECT toLowCardinality('a')) IN ('a', 'b') SETTINGS enable_scalar_subquery_optimization = 0;
