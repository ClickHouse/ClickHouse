-- The laws of Boolean algebra applied to the operands of `AND` and `OR`: identity, annihilation, idempotence and complement.
-- The rewritten filter is printed with the optimization, and the results are compared with the ones without it.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_functions_to_subcolumns = 1, optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_or_like_chain = 0;

DROP TABLE IF EXISTS t_boolean_laws;
CREATE TABLE t_boolean_laws (id UInt32, x Int32, y Int32, f Float64, n Nullable(Int32), p Bool, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_boolean_laws SELECT number, number % 10, number % 7, if(number % 9 = 0, nan, number % 10), if(number % 5 = 0, NULL, number % 10), number % 2, toString(number) FROM numbers(100);

SELECT '-- complement in AND';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE p AND NOT p) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE s LIKE '%1%' AND y > 1 AND NOT (s LIKE '%1%')) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x = y AND x != y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x IN (1, 2) AND x NOT IN (1, 2)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x < y AND x >= y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE f < y AND f >= y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x AND x = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (x = y AND x != y) OR id = 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (p AND NOT p) AND y >= 0) WHERE explain LIKE 'WHERE%';

SELECT '-- complement in OR';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE p OR NOT p) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x = y OR s = 'a' OR x != y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE n IS NULL OR n IS NOT NULL) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE n IS NULL OR n IS NOT NULL SETTINGS optimize_functions_to_subcolumns = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (x = y OR x != y) AND id = 7) WHERE explain LIKE 'WHERE%';

SELECT '-- not a complement: a comparison of a NaN, a NULL, a non-deterministic function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE f < y OR f >= y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE n AND NOT n) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE n = y OR n != y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE rand() % 2 AND NOT (rand() % 2)) WHERE explain LIKE 'WHERE%';

SELECT '-- idempotence';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE s LIKE '%1%' AND s LIKE '%1%') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x > y OR s LIKE '%1%' OR x > y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE n > y AND n > y) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x != y AND NOT (x = y) AND s = 'a') WHERE explain LIKE 'WHERE%';
SELECT '-- an operand that is not 0 or 1 stays inside the function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x AND x) WHERE explain LIKE 'WHERE%';

SELECT '-- identity and annihilation, with constants that appear after other rewrites';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (x > 5 AND x < 3) OR id = 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (x > 5 AND x < 3) OR id = 7 OR y = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE ((x > 5 AND x < 3) OR id = 7) AND y = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (x > 5 AND x < 3) AND (y = 3 OR s = 'a')) WHERE explain LIKE 'WHERE%';

SELECT '-- a Bool constant makes the result Bool, so the function stays where the type would be another without it';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE x = 1 AND true) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (p AND NOT p) OR id = 7) WHERE explain LIKE 'WHERE%';
SELECT (x = 1) AND true AS c, toTypeName(c), (x = 1) AND (y = 1) AND true AS d, toTypeName(d), (x = 1) OR false AS e, toTypeName(e) FROM t_boolean_laws WHERE id = 1;
DESCRIBE (SELECT (x = 1) AND true AS c, (x = 1) AND (y = 1) AND true AS d, (x = 1) OR false AS e, (x = 1) AND 1 AS f FROM t_boolean_laws) SETTINGS describe_compact_output = 1;

SELECT '-- the optimization is switched off';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE p AND NOT p SETTINGS optimize_redundant_logical_operands = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE s LIKE '%1%' AND s LIKE '%1%' SETTINGS optimize_redundant_logical_operands = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- an aggregate function and arrayJoin are not dropped';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() > 0 AND p AND NOT p FROM t_boolean_laws GROUP BY p) WHERE explain LIKE '%count()%';
SELECT count() FROM t_boolean_laws WHERE arrayJoin([0, 1]) = 1 AND p AND NOT p;
SELECT count() > 0 AND p AND NOT p FROM t_boolean_laws GROUP BY p ORDER BY p;

SELECT '-- the values are the same with and without the optimization, also where the filter is NULL';
SELECT
    countIf(p AND NOT p), countIf(p OR NOT p), countIf(x = y AND x != y), countIf(x = y OR x != y),
    countIf(f < y AND f >= y), countIf(f < y OR f >= y), countIf(x AND x = 0), countIf(x OR x = 0),
    countIf(n > 5 AND NOT (n > 5)), countIf(n > 5 OR NOT (n > 5)), countIf((n > 5 OR NOT (n > 5)) IS NULL),
    countIf(n IS NULL OR n IS NOT NULL), countIf(s LIKE '%1%' AND s LIKE '%1%'), countIf(x AND x), sum(x AND x AND 1),
    groupUniqArray(toTypeName(p AND NOT p)), groupUniqArray(toTypeName(x = y AND x != y)), groupUniqArray(toTypeName(n > y AND n > y))
FROM t_boolean_laws
SETTINGS optimize_redundant_logical_operands = 1;
SELECT
    countIf(p AND NOT p), countIf(p OR NOT p), countIf(x = y AND x != y), countIf(x = y OR x != y),
    countIf(f < y AND f >= y), countIf(f < y OR f >= y), countIf(x AND x = 0), countIf(x OR x = 0),
    countIf(n > 5 AND NOT (n > 5)), countIf(n > 5 OR NOT (n > 5)), countIf((n > 5 OR NOT (n > 5)) IS NULL),
    countIf(n IS NULL OR n IS NOT NULL), countIf(s LIKE '%1%' AND s LIKE '%1%'), countIf(x AND x), sum(x AND x AND 1),
    groupUniqArray(toTypeName(p AND NOT p)), groupUniqArray(toTypeName(x = y AND x != y)), groupUniqArray(toTypeName(n > y AND n > y))
FROM t_boolean_laws
SETTINGS optimize_redundant_logical_operands = 0;

SELECT '-- an operand that is not 0 or 1 keeps its duplicate: left alone it would stand for the function with its own value';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_boolean_laws WHERE (toUInt8(x + 2) AND toUInt8(x + 2) AND id >= 0) = 1) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_boolean_laws WHERE (toUInt8(x + 2) AND toUInt8(x + 2) AND id >= 0) = 1;
SELECT count() FROM t_boolean_laws WHERE (toUInt8(x + 2) AND 1 AND id >= 0) = 1;

SELECT '-- a Dynamic or a Variant value can be NULL without the type Nullable';
SELECT NOT d AND NOT NOT d AS a, NOT d OR NOT NOT d AS b FROM (SELECT if(number = 0, NULL, number)::Dynamic AS d FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 1;
SELECT NOT d AND NOT NOT d AS a, NOT d OR NOT NOT d AS b FROM (SELECT if(number = 0, NULL, number)::Dynamic AS d FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 0;
SELECT NOT v AND NOT NOT v AS a, NOT v OR NOT NOT v AS b FROM (SELECT if(number = 0, NULL, number)::Variant(UInt64, String) AS v FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 1;
SELECT NOT v AND NOT NOT v AS a, NOT v OR NOT NOT v AS b FROM (SELECT if(number = 0, NULL, number)::Variant(UInt64, String) AS v FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 0;
SELECT d = 1 AND d != 1 AS a, d = 1 OR d != 1 AS b FROM (SELECT if(number = 0, NULL, number)::Dynamic AS d FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 1;
SELECT d = 1 AND d != 1 AS a, d = 1 OR d != 1 AS b FROM (SELECT if(number = 0, NULL, number)::Dynamic AS d FROM numbers(3)) ORDER BY a NULLS FIRST, b SETTINGS optimize_redundant_logical_operands = 0;

SELECT '-- a key that is filled in: without its duplicate operand the projection would be the second key and read 0 in the first set';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, s, x = 1 AND s LIKE '%1%' AND s LIKE '%1%' AS c, count() FROM t_boolean_laws GROUP BY GROUPING SETS ((x, s), (x = 1 AND s LIKE '%1%'))) WHERE explain LIKE '%AS c,';
SELECT x, s, x = 1 AND s LIKE '%1%' AND s LIKE '%1%' AS c, count() FROM t_boolean_laws WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x, s), (x = 1 AND s LIKE '%1%')) ORDER BY ALL SETTINGS optimize_redundant_logical_operands = 1;
SELECT x, s, x = 1 AND s LIKE '%1%' AND s LIKE '%1%' AS c, count() FROM t_boolean_laws WHERE id IN (1, 2) GROUP BY GROUPING SETS ((x, s), (x = 1 AND s LIKE '%1%')) ORDER BY ALL SETTINGS optimize_redundant_logical_operands = 0;

SELECT '-- a join takes its keys out of the operands of ON, and an ASOF join and a table of the Join engine need them:';
SELECT '-- the operands of ON are kept as they are written';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.p AND NOT l.p AND l.k = r.k) WHERE explain LIKE '% ON %';
SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.p AND NOT l.p;
SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.p AND NOT l.p;
SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.p AND NOT l.p;
SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.p AND NOT l.p;
DROP TABLE IF EXISTS t_boolean_laws_join;
CREATE TABLE t_boolean_laws_join (k UInt64) ENGINE = Join(ANY, LEFT, k);
INSERT INTO t_boolean_laws_join VALUES (1);
SELECT l.k, r.k FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l LEFT ANY JOIN t_boolean_laws_join AS r ON l.k = r.k AND l.p AND NOT l.p ORDER BY l.k;
DROP TABLE t_boolean_laws_join;
SELECT '-- a subquery inside ON is a query of its own';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT number AS k, number AS ts, toBool(number % 2) AS p FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.k IN (SELECT number FROM numbers(3) WHERE number = 1 AND number = 1 AND 5)) WHERE explain LIKE '%WHERE%';

DROP TABLE t_boolean_laws;
