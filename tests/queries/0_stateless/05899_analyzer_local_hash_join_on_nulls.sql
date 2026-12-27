-- The rewrite of `a = b OR (a IS NULL AND b IS NULL)` to `a <=> b` in `JOIN ON` compares the arguments
-- with the comparison of the column sources by identity.
-- The two sides of the join are subqueries with the same content.

SET enable_analyzer = 1;

SELECT 'a = b OR (a IS NULL AND b IS NULL)';

SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a OR (l.a IS NULL AND r.a IS NULL)
ORDER BY ALL;

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a OR (l.a IS NULL AND r.a IS NULL);

SELECT 'the arguments of isNull are not the arguments of equals';

-- `l.a` in the place of `r.a`: no rewrite.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a OR (l.a IS NULL AND l.a IS NULL);

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a OR (l.a IS NULL AND r.b IS NULL);

SELECT 'a = b AND a IS NOT NULL AND b IS NOT NULL';

EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a AND l.a IS NOT NULL AND r.a IS NOT NULL;

-- `r.b` is not an argument of `equals`: no rewrite.
EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1
SELECT l.a, r.a
FROM (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS l
JOIN (SELECT nullIf(number, 0) AS a, nullIf(number, 1) AS b FROM numbers(3)) AS r
ON l.a = r.a AND l.a IS NOT NULL AND r.b IS NOT NULL;
