-- ROLLUP, CUBE and GROUPING SETS fill in the keys that are not in a grouping set. An expression that is equal to a key
-- is read from the key after aggregation, so it has the filled-in value there, while an expression that is not a key is
-- computed. The rewrites of `AND` and `OR` must not turn the second kind into the first:
--   `x = 1 AND y = 1 AND x = 1` without the redundant comparison is the key `x = 1 AND y = 1`,
--   `x = 1 OR x = 2` as `x IN (1, 2)` is the key `x IN (1, 2)`,
--   `x != 1 AND x != 2` as `x NOT IN (1, 2)` is the key `x NOT IN (1, 2)`.
-- Every query is run with the rewrite and without it: the results are the same.

SET enable_analyzer = 1;
-- These change the printed conditions and are randomized by the test runner.
SET optimize_redundant_comparisons = 1, optimize_and_compare_chain_max_hash_work = 5000000;

DROP TABLE IF EXISTS t_filled_in_keys;
CREATE TABLE t_filled_in_keys (id UInt32, x Int32, y Int32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_filled_in_keys SELECT number, number % 10, number % 7 FROM numbers(100);

SELECT '-- a redundant comparison in AND, GROUPING SETS';
SELECT x, y, x = 1 AND y = 1 AND x = 1 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x, y), (x = 1 AND y = 1)) ORDER BY ALL SETTINGS optimize_redundant_comparisons = 1;
SELECT x, y, x = 1 AND y = 1 AND x = 1 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x, y), (x = 1 AND y = 1)) ORDER BY ALL SETTINGS optimize_redundant_comparisons = 0;

SELECT '-- a chain of equalities in OR, GROUPING SETS';
SELECT x, x = 1 OR x = 2 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY GROUPING SETS ((x), (x IN (1, 2))) ORDER BY ALL SETTINGS optimize_min_equality_disjunction_chain_length = 2;
SELECT x, x = 1 OR x = 2 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY GROUPING SETS ((x), (x IN (1, 2))) ORDER BY ALL SETTINGS optimize_min_equality_disjunction_chain_length = 100;

SELECT '-- a chain of inequalities in AND, ROLLUP';
SELECT x, x != 1 AND x != 2 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY ROLLUP (x, x NOT IN (1, 2)) ORDER BY ALL SETTINGS optimize_min_inequality_conjunction_chain_length = 2;
SELECT x, x != 1 AND x != 2 AS c, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY ROLLUP (x, x NOT IN (1, 2)) ORDER BY ALL SETTINGS optimize_min_inequality_conjunction_chain_length = 100;

SELECT '-- a chain of inequalities in AND, CUBE, in HAVING';
SELECT x, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY CUBE (x, x NOT IN (1, 2)) HAVING x != 1 AND x != 2 ORDER BY ALL SETTINGS optimize_min_inequality_conjunction_chain_length = 2;
SELECT x, count() FROM t_filled_in_keys WHERE id IN (1, 2, 3) GROUP BY CUBE (x, x NOT IN (1, 2)) HAVING x != 1 AND x != 2 ORDER BY ALL SETTINGS optimize_min_inequality_conjunction_chain_length = 100;

SELECT '-- a comparison that is derived from the chain makes it the key `x = y AND y = 1 AND x = 1`, GROUPING SETS';
SELECT a.x, b.y, a.x = b.y AND b.y = 1 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), (a.x = b.y AND b.y = 1 AND a.x = 1)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, a.x = b.y AND b.y = 1 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), (a.x = b.y AND b.y = 1 AND a.x = 1)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;

SELECT '-- the derived comparison makes the expression around the chain a key, GROUPING SETS';
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), ((a.x = b.y AND b.y = 1 AND a.x = 1) + 10)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), ((a.x = b.y AND b.y = 1 AND a.x = 1) + 10)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;
SELECT '-- the chain is written both in SELECT and as a key: both get the derived comparison or none, GROUPING SETS';
SELECT a.x, b.y, a.x = b.y AND b.y = 1 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), (a.x = b.y AND b.y = 1)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, a.x = b.y AND b.y = 1 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY GROUPING SETS ((a.x, b.y), (a.x = b.y AND b.y = 1)) ORDER BY ALL SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;
SELECT '-- the derived comparison makes the expression the one that WITH FILL fills in';
SELECT (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY a.x, b.y ORDER BY ((a.x = b.y AND b.y = 1 AND a.x = 1) + 10) WITH FILL FROM 10 TO 13 SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY a.x, b.y ORDER BY ((a.x = b.y AND b.y = 1 AND a.x = 1) + 10) WITH FILL FROM 10 TO 13 SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;
SELECT '-- the derived comparison makes the expression the one before WITH FILL, which keeps its value in the rows that are added';
SELECT a.x = b.y AND b.y = 1 AS c, n FROM values('x UInt64, n UInt64', (1, 1)) AS a CROSS JOIN values('y UInt64', 1) AS b ORDER BY (a.x = b.y AND b.y = 1 AND a.x = 1), n WITH FILL FROM 0 TO 3 SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0, use_with_fill_by_sorting_prefix = 1;
SELECT a.x = b.y AND b.y = 1 AS c, n FROM values('x UInt64, n UInt64', (1, 1)) AS a CROSS JOIN values('y UInt64', 1) AS b ORDER BY (a.x = b.y AND b.y = 1 AND a.x = 1), n WITH FILL FROM 0 TO 3 SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0, use_with_fill_by_sorting_prefix = 1;
SELECT '-- or an expression of INTERPOLATE, which is calculated for them';
SELECT a.x = b.y AND b.y = 1 AS c, a.x = b.y AND b.y = 1 AND a.x = 1 AS d, n FROM values('x UInt64, n UInt64', (1, 1)) AS a CROSS JOIN values('y UInt64', 1) AS b ORDER BY n WITH FILL FROM 0 TO 3 INTERPOLATE (d AS d) SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x = b.y AND b.y = 1 AS c, a.x = b.y AND b.y = 1 AND a.x = 1 AS d, n FROM values('x UInt64, n UInt64', (1, 1)) AS a CROSS JOIN values('y UInt64', 1) AS b ORDER BY n WITH FILL FROM 0 TO 3 INTERPOLATE (d AS d) SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;
SELECT '-- the same, ROLLUP and WITH TOTALS';
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY ROLLUP (a.x, b.y, (a.x = b.y AND b.y = 1 AND a.x = 1) + 10) ORDER BY ALL SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY ROLLUP (a.x, b.y, (a.x = b.y AND b.y = 1 AND a.x = 1) + 10) ORDER BY ALL SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY a.x, b.y, (a.x = b.y AND b.y = 1 AND a.x = 1) + 10 WITH TOTALS ORDER BY ALL SETTINGS optimize_and_compare_chain = 1, optimize_redundant_comparisons = 0;
SELECT a.x, b.y, (a.x = b.y AND b.y = 1) + 10 AS c, count() FROM values('x UInt64', 1) AS a CROSS JOIN values('y UInt64', 1) AS b GROUP BY a.x, b.y, (a.x = b.y AND b.y = 1 AND a.x = 1) + 10 WITH TOTALS ORDER BY ALL SETTINGS optimize_and_compare_chain = 0, optimize_redundant_comparisons = 0;

SELECT '-- without an `and` in the keys nothing can become equal to a key: the derived hint is added to HAVING';
SELECT countIf(explain LIKE '%indexHint(%') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT x, y, count() FROM t_filled_in_keys GROUP BY GROUPING SETS ((x, y), (x, y, id)) HAVING x < y AND y < 3 SETTINGS optimize_and_compare_chain = 1);
SELECT '-- with one it is not';
SELECT countIf(explain LIKE '%indexHint(%') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT x, y, count() FROM t_filled_in_keys GROUP BY GROUPING SETS ((x, y), (x, y, x = 1 AND y = 1)) HAVING x < y AND y < 3 SETTINGS optimize_and_compare_chain = 1);

SELECT '-- a rewrite inside a subquery changes the expression around it, which then is the key: the subquery is kept whole';
SELECT x, x IN (SELECT number FROM numbers(3) WHERE number = 1 OR number = 2) AS c, count() FROM values('x UInt64', 1) GROUP BY GROUPING SETS ((x), (x IN (SELECT number FROM numbers(3) WHERE number IN (1, 2)))) ORDER BY ALL SETTINGS optimize_min_equality_disjunction_chain_length = 2;
SELECT x, x IN (SELECT number FROM numbers(3) WHERE number = 1 OR number = 2) AS c, count() FROM values('x UInt64', 1) GROUP BY GROUPING SETS ((x), (x IN (SELECT number FROM numbers(3) WHERE number IN (1, 2)))) ORDER BY ALL SETTINGS optimize_min_equality_disjunction_chain_length = 100;
SELECT x, x IN (SELECT number FROM numbers(3) WHERE number > 0 AND number > 1) AS c, count() FROM values('x UInt64', 2) GROUP BY GROUPING SETS ((x), (x IN (SELECT number FROM numbers(3) WHERE number > 1))) ORDER BY ALL SETTINGS optimize_redundant_comparisons = 1;
SELECT x, x IN (SELECT number FROM numbers(3) WHERE number > 0 AND number > 1) AS c, count() FROM values('x UInt64', 2) GROUP BY GROUPING SETS ((x), (x IN (SELECT number FROM numbers(3) WHERE number > 1))) ORDER BY ALL SETTINGS optimize_redundant_comparisons = 0;
SELECT '-- but the ON expressions of the joins inside it are rewritten: an ASOF join needs it to find its keys';
SELECT x, x IN (SELECT coalesce(a.n, 99) + coalesce(b.n, 99) FROM values('n Nullable(UInt64), ts UInt64', (NULL, 1), (1, 1)) AS a ASOF LEFT JOIN values('n Nullable(UInt64), ts UInt64', (NULL, 1), (1, 1)) AS b ON (a.n = b.n OR (isNull(a.n) AND isNull(b.n))) AND a.ts >= b.ts) AS c, count() FROM values('x UInt64', 2) GROUP BY x WITH ROLLUP ORDER BY x;
SELECT x, x IN (SELECT a.n + b.n FROM values('n UInt64, ts UInt64', (1, 1)) AS a ASOF LEFT JOIN values('n UInt64, ts UInt64', (1, 1)) AS b ON ((a.n = b.n) = 1) AND a.ts >= b.ts) AS c, count() FROM values('x UInt64', 2) GROUP BY x WITH ROLLUP ORDER BY x;
SELECT '-- a subquery of the filter, and a subquery of a query without filled-in keys, are still rewritten';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, count() FROM values('x UInt64', 1) WHERE x IN (SELECT number FROM numbers(3) WHERE number = 1 OR number = 2) GROUP BY ROLLUP (x) SETTINGS optimize_min_equality_disjunction_chain_length = 2) WHERE explain LIKE '%WHERE __table%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, x IN (SELECT number FROM numbers(3) WHERE number = 1 OR number = 2) AS c, count() FROM values('x UInt64', 1) GROUP BY x, c SETTINGS optimize_min_equality_disjunction_chain_length = 2) WHERE explain LIKE '%WHERE __table%';

SELECT '-- a key that is rewritten is not the expression that its Nullable copies for group_by_use_nulls are:';
SELECT '-- a key with a contradiction, and a key with a redundant comparison, are kept as they are written';
SELECT (number > 5 AND number < 3) AS p, count() FROM numbers(3) GROUP BY p WITH ROLLUP ORDER BY p SETTINGS group_by_use_nulls = 1, optimize_redundant_comparisons = 1;
SELECT (number > 5 AND number < 3) AS p, count() FROM numbers(3) GROUP BY p WITH ROLLUP ORDER BY p SETTINGS group_by_use_nulls = 1, optimize_redundant_comparisons = 0;
SELECT (number > 1 AND number > 0) AS p, count() FROM numbers(3) GROUP BY p WITH CUBE ORDER BY p SETTINGS group_by_use_nulls = 1, optimize_redundant_comparisons = 1;
SELECT (number > 1 AND number > 0) AS p, count() FROM numbers(3) GROUP BY p WITH CUBE ORDER BY p SETTINGS group_by_use_nulls = 1, optimize_redundant_comparisons = 0;

SELECT '-- the filter of such a query is still rewritten: it is evaluated before the keys are filled in';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, count() FROM t_filled_in_keys WHERE x = 1 AND y = 1 AND x = 1 GROUP BY GROUPING SETS ((x, y), (x = 1 AND y = 1)) SETTINGS optimize_and_compare_chain = 1) WHERE explain LIKE 'WHERE%';
SELECT '-- and so is a query whose keys are not filled in';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, y, x = 1 AND y = 1 AND x = 1 AS c, count() FROM t_filled_in_keys GROUP BY x, y SETTINGS optimize_and_compare_chain = 1) WHERE explain LIKE '%AS c,';

DROP TABLE t_filled_in_keys;
