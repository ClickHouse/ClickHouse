-- The rewrites of logical expressions in `LogicalExpressionOptimizerPass` keep the operands in hash tables
-- and compare them with the comparison of the column sources by identity.
-- `l.x` and `r.x` are columns of two subqueries with the same content: the conditions on `l.x` are combined
-- with each other, and not with the conditions on `r.x`.

SET enable_analyzer = 1;
SET optimize_min_equality_disjunction_chain_length = 3;
SET optimize_min_inequality_conjunction_chain_length = 3;
SET optimize_redundant_comparisons = 1;
SET optimize_and_compare_chain = 1;
SET optimize_and_compare_chain_max_hash_work = 5000000;
SET optimize_extract_common_expressions = 1;

SELECT '-- A chain of equalities in OR';

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x = 0 OR r.x = 1 OR l.x = 1 OR r.x = 2 OR l.x = 2 OR r.x = 1
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x = 0 OR r.x = 1 OR l.x = 1 OR r.x = 2 OR l.x = 2 OR r.x = 1;

SELECT '-- A chain of inequalities in AND';

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x != 0 AND r.x != 1 AND l.x != 1 AND r.x != 2 AND l.x != 2 AND r.x != 1
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x != 0 AND r.x != 1 AND l.x != 1 AND r.x != 2 AND l.x != 2 AND r.x != 1;

SELECT '-- Redundant comparisons with constants';

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x > 0 AND r.x < 3 AND l.x > 1 AND r.x < 2 AND l.x >= 1
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x > 0 AND r.x < 3 AND l.x > 1 AND r.x < 2 AND l.x >= 1;

SELECT '-- A chain of comparisons';

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x < r.x AND r.x < 2
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE l.x < r.x AND r.x < 2;

SELECT '-- Common expressions of disjuncts';

SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE (l.x = 1 AND r.x = 2) OR (l.x = 1 AND r.x = 1) OR (r.x = 1 AND l.x = 1)
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.x, r.x
FROM (SELECT number AS x FROM numbers(4)) AS l, (SELECT number AS x FROM numbers(4)) AS r
WHERE (l.x = 1 AND r.x = 2) OR (l.x = 1 AND r.x = 1) OR (r.x = 1 AND l.x = 1);
