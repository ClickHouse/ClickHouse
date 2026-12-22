-- `NOT` of a condition is rewritten to a condition without the negation: De Morgan's laws for `AND` and `OR`,
-- and the function with the opposite result for a comparison. The rewrite is applied only if no `NOT` is left.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_functions_to_subcolumns = 0, optimize_or_like_chain = 0, optimize_empty_string_comparisons = 0;

DROP TABLE IF EXISTS t_push_down_not;
CREATE TABLE t_push_down_not (id UInt32, x Int32, y Int32, f Float64, n Nullable(Int32), p Bool, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_push_down_not SELECT number, number % 10, number % 7, if(number % 9 = 0, nan, number % 10), if(number % 5 = 0, NULL, number % 10), number % 2, toString(number) FROM numbers(1000);

SELECT '-- the opposite function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x < y)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x < 3.5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x IN (1, 2))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (s NOT LIKE '%1%')) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (n IS NULL)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (n >= 5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT empty(s)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x IN (SELECT number FROM numbers(3)))) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_push_down_not WHERE NOT (x IN (SELECT number FROM numbers(3)));
SELECT x IN (SELECT number FROM numbers(3)) AS c, NOT c AS d, count() FROM t_push_down_not GROUP BY c, d ORDER BY c;
SELECT '-- De Morgan''s laws';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 AND y IN (2, 3))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))) WHERE explain LIKE 'WHERE%';
SELECT '-- double negation';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (s LIKE '%1%'))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (x = 1) OR NOT (y = 2))) WHERE explain LIKE 'WHERE%';
SELECT '-- the comparison rewrites see the comparisons';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (x = 1) OR NOT (x != 1))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (x > 5) OR NOT (x > 3))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x <= 5 OR x >= 3)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (y > 5 AND x = y) OR NOT (x < 3))) WHERE explain LIKE 'WHERE%';
SELECT '-- the primary key is used';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_push_down_not WHERE NOT (id != 7 OR x < 0) SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition: %';

SELECT '-- kept: an operand that has no opposite, a float that can be a NaN, a number that is not 0 or 1';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (p AND x = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f < 5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f < y OR x = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT x)) WHERE explain LIKE 'WHERE%';
SELECT '-- but a float is compared for equality';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f = 5)) WHERE explain LIKE 'WHERE%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 AND y IN (2, 3)) SETTINGS optimize_push_down_not = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the values and the types are the same with and without the optimization, also where the result is NULL or the value a NaN';
SELECT
    countIf(NOT (x = 1)), countIf(NOT (x < y)), countIf(NOT (x < 3.5)), countIf(NOT (x IN (1, 2))), countIf(NOT (s NOT LIKE '%1%')),
    countIf(NOT (n IS NULL)), countIf(NOT (n >= 5)), countIf((NOT (n >= 5)) IS NULL), countIf(NOT empty(s)),
    countIf(NOT (x = 1 AND y IN (2, 3))), countIf(NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))), countIf(NOT (n = 5 OR n < 3)), countIf((NOT (n = 5 OR n < 3)) IS NULL),
    countIf(NOT (NOT (s LIKE '%1%'))), countIf(NOT (NOT (x > 5) OR NOT (x > 3))), countIf(NOT (x <= 5 OR x >= 3)),
    countIf(NOT (f < 5)), countIf(NOT (f < y OR x = 1)), countIf(NOT (f = 5)), countIf(NOT (NOT x)),
    groupUniqArray(toTypeName(NOT (x = 1 AND y IN (2, 3)))), groupUniqArray(toTypeName(NOT (n = 5 OR n < 3))), groupUniqArray(toTypeName(NOT (NOT (s LIKE '%1%'))))
FROM t_push_down_not
SETTINGS optimize_push_down_not = 1;
SELECT
    countIf(NOT (x = 1)), countIf(NOT (x < y)), countIf(NOT (x < 3.5)), countIf(NOT (x IN (1, 2))), countIf(NOT (s NOT LIKE '%1%')),
    countIf(NOT (n IS NULL)), countIf(NOT (n >= 5)), countIf((NOT (n >= 5)) IS NULL), countIf(NOT empty(s)),
    countIf(NOT (x = 1 AND y IN (2, 3))), countIf(NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))), countIf(NOT (n = 5 OR n < 3)), countIf((NOT (n = 5 OR n < 3)) IS NULL),
    countIf(NOT (NOT (s LIKE '%1%'))), countIf(NOT (NOT (x > 5) OR NOT (x > 3))), countIf(NOT (x <= 5 OR x >= 3)),
    countIf(NOT (f < 5)), countIf(NOT (f < y OR x = 1)), countIf(NOT (f = 5)), countIf(NOT (NOT x)),
    groupUniqArray(toTypeName(NOT (x = 1 AND y IN (2, 3)))), groupUniqArray(toTypeName(NOT (n = 5 OR n < 3))), groupUniqArray(toTypeName(NOT (NOT (s LIKE '%1%'))))
FROM t_push_down_not
SETTINGS optimize_push_down_not = 0;

SELECT '-- an expression that is read from a GROUP BY key is not taken apart';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT NOT (x = 1 OR y = 1) AS c, count() FROM t_push_down_not GROUP BY x = 1, y = 1) WHERE explain LIKE '%AS c,';
SELECT NOT (x = 1 OR y = 1) AS c, count() FROM t_push_down_not GROUP BY x = 1, y = 1 ORDER BY ALL;
SELECT NOT (x = 1) AS c, count() FROM t_push_down_not GROUP BY NOT (x = 1) ORDER BY ALL;
SELECT '-- a key that is filled in: as `x != 1` the projection would be the second key and read 0 in the first set';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, NOT (x = 1) AS c, count() FROM t_push_down_not GROUP BY GROUPING SETS ((x), (x != 1))) WHERE explain LIKE '%AS c,';
SELECT x, NOT (x = 1) AS c, count() FROM t_push_down_not WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x), (x != 1)) ORDER BY ALL SETTINGS optimize_push_down_not = 1;
SELECT x, NOT (x = 1) AS c, count() FROM t_push_down_not WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x), (x != 1)) ORDER BY ALL SETTINGS optimize_push_down_not = 0;

SELECT '-- JOIN ON: the negated inequality is a join key';
SELECT count() FROM t_push_down_not AS a INNER JOIN t_push_down_not AS b ON NOT (a.id != b.id) WHERE a.id < 10;

DROP TABLE t_push_down_not;
