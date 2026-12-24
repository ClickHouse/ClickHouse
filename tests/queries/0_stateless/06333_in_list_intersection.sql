-- Lists of constants for one expression in an AND chain are intersected with each other
-- and with the comparisons of the expression with constants.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, transform_null_in = 0;
SET optimize_min_equality_disjunction_chain_length = 3;

DROP TABLE IF EXISTS t_in_lists;
CREATE TABLE t_in_lists
(
    id UInt32, x Int32, y Int32, f Float64, n Nullable(Int32), s String, lc LowCardinality(String), d Date, e Enum8('a' = 1, 'b' = 2, 'c' = 3)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_in_lists SELECT
    number, number % 10, number % 7, number % 10, if(number % 5 = 0, NULL, number % 10), toString(number % 10), toString(number % 3),
    toDate('2024-01-01') + number % 10, number % 3 + 1
FROM numbers(1000);

SELECT '-- two lists';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2, 3) AND y = 1 AND x IN (2, 3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN [1, 2, 3] AND x IN (2, 3) AND x IN (3, 5)) WHERE explain LIKE 'WHERE%';
SELECT '-- a list and an excluded list';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x NOT IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2, 3) AND x NOT IN (2, 9)) WHERE explain LIKE 'WHERE%';
SELECT '-- a list and comparisons';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2, 5, 7) AND x > 1 AND x <= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2, 3) AND x IN (2, 3, 4) AND x != 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x = 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x = 5) WHERE explain LIKE 'WHERE%';
SELECT '-- a chain of equalities is a list';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE (x = 1 OR x = 2) AND (x = 3 OR x = 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE (x = 1 OR x = 2) AND (x = 2 OR x = 3) AND x != 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE (x = 1 OR x = 2) AND x IN (2, 3)) WHERE explain LIKE 'WHERE%';
SELECT '-- other types';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE s IN ('1', '2', '3') AND s IN ('2', '3', '4') AND s < '3') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE lc IN ('1', '2') AND lc IN ('2', '0') AND y = 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE d IN ('2024-01-02', '2024-01-03', '2024-01-04') AND d > '2024-01-02') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE e IN ('a', 'b') AND e IN ('b', 'c')) WHERE explain LIKE 'WHERE%';

SELECT '-- kept: one list, lists of different expressions, a float, a Nullable, a constant that is not a value of the type,';
SELECT '-- excluded lists alone, a chain of equalities alone, a subquery, a non-deterministic function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND y > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND y IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE f IN (1, 2) AND f IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE n IN (1, 2) AND n IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2.5) AND x IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x NOT IN (1, 2) AND x NOT IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE (x = 1 OR x = 2) AND y = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x IN (SELECT 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE rand() % 9 IN (1, 2) AND rand() % 9 IN (3, 4)) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a String is compared with a FixedString after padding, which is not the order of the values of the list';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE s IN ('1', '2') AND s <= toFixedString('1', 2)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM t_in_lists WHERE s IN ('1', '2') AND s <= toFixedString('1', 2);
SELECT count() FROM t_in_lists WHERE s IN ('1', '2') AND s IN (toFixedString('1', 2), '2');
SELECT '-- kept: an element that the function converts to another value than a plain conversion to the type of the expression:';
SELECT '-- a Bool in a list for a String is the string true and not 1, a value inside a Dynamic has a type of its own';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM values('s String', ('true'), ('1')) WHERE s IN (true, 'z') AND s IN ('true', '1')) WHERE explain LIKE 'WHERE%';
SELECT s FROM values('s String', ('true'), ('1')) WHERE s IN (true, 'z') AND s IN ('true', '1');
SELECT s FROM values('s String', ('true'), ('1')) WHERE s IN [true, false] AND s IN ('true', '1');
SELECT d FROM values('d DateTime(\'UTC\')', ('2020-01-01 00:00:00'), ('1970-01-01 05:04:22')) WHERE d IN (toDate('2020-01-01')::Dynamic, toDateTime('2000-01-01 00:00:00', 'UTC')::Dynamic) AND d IN ('2020-01-01 00:00:00', '1970-01-01 05:04:22');
SELECT '-- nor a Bool in a list for an integer: it is 1 for the function whatever number the constant holds';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (true, 2, 3) AND x IN (1, 2)) WHERE explain LIKE 'WHERE%';
SELECT groupArray(x) FROM values('x UInt8', 1, 2, 3) WHERE x IN (reinterpret(toUInt8(2), 'Bool'), 3) AND x IN (1, 2);
SELECT groupArray(x) FROM values('x UInt8', 1, 2, 3) WHERE x NOT IN (reinterpret(toUInt8(2), 'Bool'), 3) AND x IN (1, 2);
SELECT groupArray(x) FROM values('x UInt8', 1, 2, 3) WHERE x IN [reinterpret(toUInt8(2), 'Bool')] AND x IN (1, 2);
SELECT '-- nor the comparisons of a Bool expression, which see the number that it holds';
SELECT groupArray(toUInt8(b)) FROM (SELECT reinterpret(toUInt8(number), 'Bool') AS b FROM numbers(5)) WHERE (b = 1 OR b = 2 OR b = 3) AND (b = 2 OR b = 3 OR b = 4) SETTINGS optimize_min_equality_disjunction_chain_length = 4;
SELECT groupArray(toUInt8(b)) FROM (SELECT reinterpret(toUInt8(number), 'Bool') AS b FROM numbers(5)) WHERE (b = 1 OR b = 2) AND b IN (true, false);
SELECT '-- nor an expression of a type with a custom name, which can be a Bool inside';
SELECT groupArray(toUInt8(b)) FROM values('b SimpleAggregateFunction(any, Bool)', false, true) WHERE b IN (2, 3, 4) AND b IN (2, 3, 5);
SELECT groupArray(toUInt8(b)) FROM values('b SimpleAggregateFunction(any, Bool)', false, true) WHERE (b = 2 OR b = 3) AND (b = 3 OR b = 4);
SELECT groupArray(x) FROM values('x SimpleAggregateFunction(max, UInt8)', 1, 2, 3) WHERE x IN (1, 2) AND x IN (2, 3);
SELECT '-- repeated values, and long lists: the values are not compared each with each';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2, 3, 2, 1) AND x IN (3, 2, 4, 2)) WHERE explain LIKE 'WHERE%';
SELECT count() FROM numbers(10) WHERE number IN range(100000) AND number % 2 = 0;
SELECT count() FROM numbers(200000) WHERE number IN range(100000) AND number IN range(50000, 150000);
SELECT count() FROM numbers(200000) WHERE number IN range(100000) AND number NOT IN range(50000, 150000) AND number > 10 AND number != 20;
SELECT '-- kept: the ON expression of a join, which takes its keys out of the operands';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts IN (1, 2) AND l.ts IN (3, 4)) WHERE explain LIKE '% ON %';
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts IN (1, 2) AND l.ts IN (3, 4);
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k IN (1, 2) AND l.k IN (3, 4);
SELECT '-- kept: the clauses after aggregation of a query whose keys are filled in. As `x = 0` the expression would be the key';
SELECT '-- and read 0 in the row of the empty set; and a key keeps the form that its copies for group_by_use_nulls have';
SELECT grouping(x, k) AS g, x = 0 AS k, x IN (0, 1) AND x IN (0, 2) AS p FROM values('x UInt8', 0) GROUP BY GROUPING SETS ((x, k), ()) ORDER BY g;
SELECT grouping(x, k) AS g, x = 0 AS k FROM values('x UInt8', 0) GROUP BY GROUPING SETS ((x, k), ()) HAVING x IN (0, 1) AND x IN (0, 2) ORDER BY g;
SELECT x IN (0, 1) AND x IN (0, 2) AS p, x = 0 AS k, count() FROM values('x UInt8', 0, 3) GROUP BY ROLLUP (x, k) ORDER BY ALL;
SELECT (number IN (0, 1) AND number IN (1, 2)) AS p, count() FROM numbers(3) GROUP BY p WITH ROLLUP ORDER BY p SETTINGS group_by_use_nulls = 1;
SELECT (number IN (0, 1) AND number IN (1, 2)) AS p, count() FROM numbers(3) GROUP BY p WITH TOTALS ORDER BY p;
SELECT '-- the filter of such a query, and a query without filled-in keys, are still rewritten';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT x, count() FROM t_in_lists WHERE x IN (0, 1) AND x IN (0, 2) GROUP BY ROLLUP (x, x = 0)) WHERE explain LIKE 'WHERE%';
SELECT (number IN (0, 1) AND number IN (1, 2)) AS p, count() FROM numbers(3) GROUP BY p ORDER BY p;
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_in_lists WHERE x IN (1, 2) AND x IN (3, 4) SETTINGS optimize_redundant_comparisons = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the values are the same with and without the optimization';
SELECT
    countIf(x IN (1, 2) AND x IN (3, 4)), countIf(x IN (1, 2, 3) AND y = 1 AND x IN (2, 3, 4)), countIf(x IN [1, 2, 3] AND x IN (2, 3) AND x IN (3, 5)),
    countIf(x IN (1, 2) AND x NOT IN (3, 4)), countIf(x IN (1, 2, 3) AND x NOT IN (2, 9)),
    countIf(x IN (1, 2) AND x > 0), countIf(x IN (1, 2, 5, 7) AND x > 1 AND x <= 5), countIf(x IN (1, 2, 3) AND x IN (2, 3, 4) AND x != 3), countIf(x IN (1, 2) AND x = 2), countIf(x IN (1, 2) AND x = 5),
    countIf((x = 1 OR x = 2) AND (x = 3 OR x = 4)), countIf((x = 1 OR x = 2) AND (x = 2 OR x = 3) AND x != 2), countIf((x = 1 OR x = 2) AND x IN (2, 3)),
    countIf(s IN ('1', '2', '3') AND s IN ('2', '3', '4') AND s < '3'), countIf(lc IN ('1', '2') AND lc IN ('2', '0') AND y = 1),
    countIf(d IN ('2024-01-02', '2024-01-03', '2024-01-04') AND d > '2024-01-02'), countIf(e IN ('a', 'b') AND e IN ('b', 'c')),
    countIf(f IN (1, 2) AND f IN (3, 4)), countIf(n IN (1, 2) AND n IN (3, 4)), countIf(x IN (1, 2.5) AND x IN (3, 4)), countIf(x NOT IN (1, 2) AND x NOT IN (3, 4)),
    groupUniqArray(toTypeName(x IN (1, 2, 3) AND x IN (2, 3, 4))), groupUniqArray(toTypeName(lc IN ('1', '2') AND lc IN ('2', '0'))), groupUniqArray(toTypeName(x IN (1, 2) AND x = 2))
FROM t_in_lists
SETTINGS optimize_redundant_comparisons = 1;
SELECT
    countIf(x IN (1, 2) AND x IN (3, 4)), countIf(x IN (1, 2, 3) AND y = 1 AND x IN (2, 3, 4)), countIf(x IN [1, 2, 3] AND x IN (2, 3) AND x IN (3, 5)),
    countIf(x IN (1, 2) AND x NOT IN (3, 4)), countIf(x IN (1, 2, 3) AND x NOT IN (2, 9)),
    countIf(x IN (1, 2) AND x > 0), countIf(x IN (1, 2, 5, 7) AND x > 1 AND x <= 5), countIf(x IN (1, 2, 3) AND x IN (2, 3, 4) AND x != 3), countIf(x IN (1, 2) AND x = 2), countIf(x IN (1, 2) AND x = 5),
    countIf((x = 1 OR x = 2) AND (x = 3 OR x = 4)), countIf((x = 1 OR x = 2) AND (x = 2 OR x = 3) AND x != 2), countIf((x = 1 OR x = 2) AND x IN (2, 3)),
    countIf(s IN ('1', '2', '3') AND s IN ('2', '3', '4') AND s < '3'), countIf(lc IN ('1', '2') AND lc IN ('2', '0') AND y = 1),
    countIf(d IN ('2024-01-02', '2024-01-03', '2024-01-04') AND d > '2024-01-02'), countIf(e IN ('a', 'b') AND e IN ('b', 'c')),
    countIf(f IN (1, 2) AND f IN (3, 4)), countIf(n IN (1, 2) AND n IN (3, 4)), countIf(x IN (1, 2.5) AND x IN (3, 4)), countIf(x NOT IN (1, 2) AND x NOT IN (3, 4)),
    groupUniqArray(toTypeName(x IN (1, 2, 3) AND x IN (2, 3, 4))), groupUniqArray(toTypeName(lc IN ('1', '2') AND lc IN ('2', '0'))), groupUniqArray(toTypeName(x IN (1, 2) AND x = 2))
FROM t_in_lists
SETTINGS optimize_redundant_comparisons = 0;

DROP TABLE t_in_lists;

-- Intersecting an OR of Date or Date32 comparisons must produce valid DateTime tuple elements.
DROP TABLE IF EXISTS t_in_list_dt;
CREATE TABLE t_in_list_dt (x DateTime) ENGINE = Memory;
INSERT INTO t_in_list_dt VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00'), ('2024-01-03 00:00:00');

SET optimize_redundant_comparisons = 1, optimize_min_equality_disjunction_chain_length = 4;
SELECT count() FROM t_in_list_dt
WHERE (x = toDate('2024-01-01') OR x = toDate('2024-01-02') OR x = toDate('2024-01-03'))
    AND x != '2024-01-03 00:00:00';
SELECT count() FROM t_in_list_dt
WHERE (x = toDate32('2024-01-01') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x IN ('2024-01-02 00:00:00', '2024-01-03 00:00:00', '2024-01-04 00:00:00');
SELECT count() FROM t_in_list_dt
WHERE (x = toDate32('1969-12-31') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x != '2024-01-03 00:00:00';

DROP TABLE t_in_list_dt;

-- Midnight in Tokyo is not midnight UTC. Converting the list must not change which rows match.
SET session_timezone = 'Asia/Tokyo';
CREATE TABLE t_in_list_utc (x DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_in_list_utc VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00');
SELECT count() FROM t_in_list_utc
WHERE (x = toDate32('2024-01-01') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x != '2024-01-03 00:00:00';
DROP TABLE t_in_list_utc;
