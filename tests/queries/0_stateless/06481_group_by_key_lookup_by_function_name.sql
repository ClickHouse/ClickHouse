-- A function is looked up among the GROUP BY keys only when it has the name of a key.
-- The functions with the name of a key that are not keys, and the keys repeated in other clauses, are still told apart.

SET enable_analyzer = 1, optimize_and_compare_chain = 1;

-- functions with the name of the key above and below the key
SELECT number + 1 AS k, k + 1, (number + 1) + 1, count() FROM numbers(3) GROUP BY k ORDER BY k;
SELECT (number + 1) + 1 AS k, k + 1, count() FROM numbers(3) GROUP BY k ORDER BY k;
SELECT number = 1 AS k, (k = 1) = 1, count() FROM numbers(4) GROUP BY k HAVING (k = 1) = 1 ORDER BY k;

-- the name of the key, other arguments
SELECT number + 1 AS k, number + 2 FROM numbers(3) GROUP BY k; -- { serverError NOT_AN_AGGREGATE }
SELECT (number + 1) + 1 AS k, number + 1 FROM numbers(3) GROUP BY k; -- { serverError NOT_AN_AGGREGATE }
SELECT number + 1 AS k, count() FROM numbers(3) GROUP BY k HAVING number + 2 > 0; -- { serverError NOT_AN_AGGREGATE }

-- another function, a column key, a constant key
SELECT number + 1 AS k, toString(number) FROM numbers(3) GROUP BY k; -- { serverError NOT_AN_AGGREGATE }
SELECT number AS k, k + 1, toString(k + 1) FROM numbers(3) GROUP BY k ORDER BY k;
SELECT number AS k, number + 1 AS k2, k + 1, k2 + 1 FROM numbers(3) GROUP BY k, k2 ORDER BY k;
SELECT 1 AS k, k + 1, count() FROM numbers(3) GROUP BY k;

-- the keys become Nullable
SELECT number + 1 AS k, k + 1, toTypeName(k) FROM numbers(2) GROUP BY ROLLUP(k) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT number % 2 AS a, number % 3 AS b, a + 1, grouping(a, b) FROM numbers(6) GROUP BY GROUPING SETS ((a, b), (a)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT number % 2 AS a, grouping(number % 3) FROM numbers(6) GROUP BY a; -- { serverError BAD_ARGUMENTS }

-- inside a lambda and inside an aggregate function
SELECT number + 1 AS k, arrayMap(x -> x + (number + 1), [k]), sum(number + 2) FROM numbers(3) GROUP BY k ORDER BY k;

-- the keys are repeated in SELECT, WHERE and HAVING: the filter before aggregation is rewritten, the one after it reads the keys
SELECT number != 1 AS k1, number != 2 AS k2, count() FROM numbers(5) WHERE k1 OR k2 GROUP BY k1, k2 HAVING k1 AND k2;
SELECT number = 1 AS k1, number = 2 AS k2, number = 3 AS k3, k1 OR k2 OR k3 AS r, count() FROM numbers(5) WHERE k1 OR k2 OR k3 GROUP BY k1, k2, k3 HAVING r ORDER BY ALL;
SELECT countIf(explain LIKE '%WHERE in(%'), countIf(explain LIKE '%HAVING or(equals(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT number = 1 AS k1, number = 2 AS k2, number = 3 AS k3, count() FROM numbers(5) WHERE k1 OR k2 OR k3 GROUP BY k1, k2, k3 HAVING k1 OR k2 OR k3);
-- no function reads a key after aggregation: the filter is rewritten as well
SELECT countIf(explain LIKE '%WHERE in(%')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT number = 1 AS k1, number = 2 AS k2, number = 3 AS k3, count() FROM numbers(5) WHERE k1 OR k2 OR k3 GROUP BY k1, k2, k3);
