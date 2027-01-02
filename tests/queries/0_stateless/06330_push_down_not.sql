-- `NOT` is pushed down where the result is a better condition: through `OR` by De Morgan's law, which gives a conjunction,
-- and into a function with a negation in its name or an order comparison, which gives a function without a negation.
-- `NOT` of a conjunction, of `=`, of `IN` and of `LIKE` is kept as it is written.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_functions_to_subcolumns = 0, optimize_or_like_chain = 0, optimize_empty_string_comparisons = 0;

DROP TABLE IF EXISTS t_push_down_not;
CREATE TABLE t_push_down_not (id UInt32, x Int32, y Int32, f Float64, n Nullable(Int32), p Bool, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_push_down_not SELECT number, number % 10, number % 7, if(number % 9 = 0, nan, number % 10), if(number % 5 = 0, NULL, number % 10), number % 2, toString(number) FROM numbers(1000);

SELECT '-- the function without the negation in its name, and the other order comparison';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x != 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x < y)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x < 3.5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x NOT IN (1, 2))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (s NOT LIKE '%1%')) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (n IS NULL)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (n IS NOT NULL)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (n >= 5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT notEmpty(s)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x NOT IN (SELECT number FROM numbers(3)))) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_push_down_not WHERE NOT (x NOT IN (SELECT number FROM numbers(3)));
SELECT x NOT IN (SELECT number FROM numbers(3)) AS c, NOT c AS d, count() FROM t_push_down_not GROUP BY c, d ORDER BY c;
SELECT '-- kept: a function without a negation in its name';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x IN (1, 2))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (s LIKE '%1%')) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT empty(s)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x IN (SELECT number FROM numbers(3)))) WHERE explain LIKE 'WHERE%';
SELECT '-- the law of De Morgan for a disjunction';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 OR y NOT IN (2, 3) OR x < 5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x != 1 OR NOT (y = 2))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 OR (y != 2 OR p))) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a conjunction, as a disjunction is not a better condition';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x = 1 AND y IN (2, 3))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x < 1 AND y != 2)) WHERE explain LIKE 'WHERE%';
SELECT '-- double negation';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (s LIKE '%1%'))) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (x = 1 AND y = 2))) WHERE explain LIKE 'WHERE%';
SELECT '-- the comparison rewrites see the comparisons';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x <= 5 OR x >= 3)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x <= 5 OR x <= 3)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT (y > 5 AND x = y) OR x >= 3)) WHERE explain LIKE 'WHERE%';
SELECT '-- the primary key is used';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_push_down_not WHERE NOT (id != 7 OR x < 0) SETTINGS enable_parallel_replicas = 0) WHERE explain LIKE '%Condition: %';

SELECT '-- kept: an order comparison of a float, which can be a NaN, and the double negation of a number that is not 0 or 1';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f < 5)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f < y OR x = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (NOT x)) WHERE explain LIKE 'WHERE%';
SELECT '-- but a float is compared for inequality';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (f != 5)) WHERE explain LIKE 'WHERE%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_push_down_not WHERE NOT (x != 1 OR y < 2) SETTINGS optimize_push_down_not = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the values and the types are the same with and without the optimization, also where the result is NULL or the value a NaN';
SELECT
    countIf(NOT (x != 1)),
    countIf(NOT (x < y)),
    countIf(NOT (x < 3.5)),
    countIf(NOT (x NOT IN (1, 2))),
    countIf(NOT (s NOT LIKE '%1%')),
    countIf(NOT (n IS NULL)),
    countIf(NOT (n IS NOT NULL)),
    countIf(NOT (n >= 5)),
    countIf(NOT notEmpty(s)),
    countIf(NOT (x = 1)),
    countIf(NOT (x IN (1, 2))),
    countIf(NOT (s LIKE '%1%')),
    countIf(NOT empty(s)),
    countIf(NOT (x = 1 OR y NOT IN (2, 3) OR x < 5)),
    countIf(NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))),
    countIf(NOT (x != 1 OR NOT (y = 2))),
    countIf(NOT (x = 1 OR (y != 2 OR p))),
    countIf(NOT (x = 1 AND y IN (2, 3))),
    countIf(NOT (x < 1 AND y != 2)),
    countIf(NOT (NOT (s LIKE '%1%'))),
    countIf(NOT (NOT (x = 1 AND y = 2))),
    countIf(NOT (x <= 5 OR x >= 3)),
    countIf(NOT (x <= 5 OR x <= 3)),
    countIf(NOT (NOT (y > 5 AND x = y) OR x >= 3)),
    countIf(NOT (f < 5)),
    countIf(NOT (f < y OR x = 1)),
    countIf(NOT (NOT x)),
    countIf(NOT (f != 5)),
    countIf(NOT (n = 5 OR n < 3)),
    countIf(NOT (n != 5 OR p)),
    countIf((NOT (n >= 5)) IS NULL), countIf((NOT (n = 5 OR n < 3)) IS NULL), countIf((NOT (n != 5 OR p)) IS NULL),
    groupUniqArray(toTypeName(NOT (x = 1 OR y NOT IN (2, 3) OR x < 5))), groupUniqArray(toTypeName(NOT (n = 5 OR n < 3))), groupUniqArray(toTypeName(NOT (NOT (s LIKE '%1%')))), groupUniqArray(toTypeName(NOT (n >= 5)))
FROM t_push_down_not
SETTINGS optimize_push_down_not = 1;
SELECT
    countIf(NOT (x != 1)),
    countIf(NOT (x < y)),
    countIf(NOT (x < 3.5)),
    countIf(NOT (x NOT IN (1, 2))),
    countIf(NOT (s NOT LIKE '%1%')),
    countIf(NOT (n IS NULL)),
    countIf(NOT (n IS NOT NULL)),
    countIf(NOT (n >= 5)),
    countIf(NOT notEmpty(s)),
    countIf(NOT (x = 1)),
    countIf(NOT (x IN (1, 2))),
    countIf(NOT (s LIKE '%1%')),
    countIf(NOT empty(s)),
    countIf(NOT (x = 1 OR y NOT IN (2, 3) OR x < 5)),
    countIf(NOT (x = 1 OR (y > 2 AND s LIKE '%1%'))),
    countIf(NOT (x != 1 OR NOT (y = 2))),
    countIf(NOT (x = 1 OR (y != 2 OR p))),
    countIf(NOT (x = 1 AND y IN (2, 3))),
    countIf(NOT (x < 1 AND y != 2)),
    countIf(NOT (NOT (s LIKE '%1%'))),
    countIf(NOT (NOT (x = 1 AND y = 2))),
    countIf(NOT (x <= 5 OR x >= 3)),
    countIf(NOT (x <= 5 OR x <= 3)),
    countIf(NOT (NOT (y > 5 AND x = y) OR x >= 3)),
    countIf(NOT (f < 5)),
    countIf(NOT (f < y OR x = 1)),
    countIf(NOT (NOT x)),
    countIf(NOT (f != 5)),
    countIf(NOT (n = 5 OR n < 3)),
    countIf(NOT (n != 5 OR p)),
    countIf((NOT (n >= 5)) IS NULL), countIf((NOT (n = 5 OR n < 3)) IS NULL), countIf((NOT (n != 5 OR p)) IS NULL),
    groupUniqArray(toTypeName(NOT (x = 1 OR y NOT IN (2, 3) OR x < 5))), groupUniqArray(toTypeName(NOT (n = 5 OR n < 3))), groupUniqArray(toTypeName(NOT (NOT (s LIKE '%1%')))), groupUniqArray(toTypeName(NOT (n >= 5)))
FROM t_push_down_not
SETTINGS optimize_push_down_not = 0;

SELECT '-- an expression that is read from a GROUP BY key is not taken apart';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT NOT (x != 1 OR y < 1) AS c, count() FROM t_push_down_not GROUP BY x != 1, y < 1) WHERE explain LIKE '%AS c,';
SELECT NOT (x != 1 OR y < 1) AS c, count() FROM t_push_down_not GROUP BY x != 1, y < 1 ORDER BY ALL;
SELECT NOT (x != 1) AS c, count() FROM t_push_down_not GROUP BY NOT (x != 1) ORDER BY ALL;
SELECT '-- a key that is filled in: as `x = 1` the projection would be the second key and read 0 in the first set';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, NOT (x != 1) AS c, count() FROM t_push_down_not GROUP BY GROUPING SETS ((x), (x = 1))) WHERE explain LIKE '%AS c,';
SELECT x, NOT (x != 1) AS c, count() FROM t_push_down_not WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x), (x = 1)) ORDER BY ALL SETTINGS optimize_push_down_not = 1;
SELECT x, NOT (x != 1) AS c, count() FROM t_push_down_not WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x), (x = 1)) ORDER BY ALL SETTINGS optimize_push_down_not = 0;

SELECT '-- JOIN ON: the negated inequality is a join key';
SELECT count() FROM t_push_down_not AS a INNER JOIN t_push_down_not AS b ON NOT (a.id != b.id) WHERE a.id < 10;

DROP TABLE t_push_down_not;
