-- Two strict bounds with no integer between them cannot hold together for an expression whose values are integers:
-- `x > 1 AND x < 2` is `false` for a number, a date, a time in seconds and an enum.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0;
SET optimize_redundant_comparisons = 1, optimize_and_compare_chain_max_hash_work = 5000000;

DROP TABLE IF EXISTS t_empty_integer_range;
CREATE TABLE t_empty_integer_range
(
    id UInt32, x Int32, u UInt64, i Int64, b Bool, f Float64, d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'),
    e Enum8('a' = 1, 'b' = 2, 'd' = 4), n Nullable(Int32), dec Decimal(9, 2), big Int128, s String
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_empty_integer_range SELECT
    number, number % 10 - 5, number % 10, toInt64(number % 10) - 5, number % 2, number % 20 / 2 - 5,
    toDate('2020-01-01') + number % 10, toDate32('2020-01-01') + number % 10, toDateTime('2020-01-01 00:00:00', 'UTC') + number % 10,
    toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + number % 10 / 2,
    ['a', 'b', 'd'][number % 3 + 1], if(number % 5 = 0, NULL, number % 10 - 5), number % 20 / 2 - 5, number % 10 - 5, toString(number % 10)
FROM numbers(1000);

SELECT '-- no integer is between the bounds';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND x < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE 2 > x AND 1 < x) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x < -1 AND x > -2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND id = 7 AND x < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE u > 0 AND u < 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE i > -1 AND i < 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE u > 9223372036854775807 AND u < 9223372036854775808) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE b > 0 AND b < 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE d > '2020-01-01' AND d < '2020-01-02') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE d32 > '2020-01-01' AND d32 < '2020-01-02') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE dt > '2020-01-01 00:00:01' AND dt < '2020-01-01 00:00:02') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE e > 'a' AND e < 'b') WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a value is between the bounds, or can be: a bound that is not strict, a float, a decimal, a time with a fraction,';
SELECT '-- enum values that are not adjacent; an integer that is wider than 64 bits and a Nullable are not analyzed';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND x < 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x >= 1 AND x < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND x <= 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE f > 1 AND f < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE dec > 1 AND dec < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE dt64 > '2020-01-01 00:00:01' AND dt64 < '2020-01-01 00:00:02') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE e > 'b' AND e < 'd') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE big > 1 AND big < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE n > 1 AND n < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE s > '1' AND s < '2') WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND u < 2) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: the ON expression of a join, which takes its keys out of the operands';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.k > 1 AND l.k < 2) WHERE explain LIKE '% ON %';
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.k > 1 AND l.k < 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF LEFT JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 1 AND l.k < 2;
SELECT count() FROM (SELECT number AS k, number AS ts FROM numbers(3)) AS l ASOF INNER JOIN (SELECT number AS k, number AS ts FROM numbers(3)) AS r ON l.k = r.k AND l.ts >= r.ts AND l.k > 1 AND l.k < 2;
SELECT '-- kept: the clauses after aggregation of a query whose keys are filled in';
SELECT (number > 1 AND number < 2) AS p, count() FROM numbers(3) GROUP BY p WITH ROLLUP ORDER BY p SETTINGS group_by_use_nulls = 1;
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT number, number > 1 AND number < 2 AS c FROM numbers(3) GROUP BY ROLLUP (number, number > 1)) WHERE explain LIKE '%AS c%';
SELECT '-- the filter of such a query is still folded';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT number, count() FROM numbers(3) WHERE number > 1 AND number < 2 GROUP BY ROLLUP (number, number > 1)) WHERE explain LIKE 'WHERE%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_empty_integer_range WHERE x > 1 AND x < 2 SETTINGS optimize_redundant_comparisons = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the rows are the same with and without the optimization';
SELECT
    countIf(x > 1 AND x < 2),
    countIf(2 > x AND 1 < x),
    countIf(x < -1 AND x > -2),
    countIf(x > 1 AND id = 7 AND x < 2),
    countIf(u > 0 AND u < 1),
    countIf(i > -1 AND i < 0),
    countIf(u > 9223372036854775807 AND u < 9223372036854775808),
    countIf(b > 0 AND b < 1),
    countIf(d > '2020-01-01' AND d < '2020-01-02'),
    countIf(d32 > '2020-01-01' AND d32 < '2020-01-02'),
    countIf(dt > '2020-01-01 00:00:01' AND dt < '2020-01-01 00:00:02'),
    countIf(e > 'a' AND e < 'b'),
    countIf(x > 1 AND x < 3),
    countIf(x >= 1 AND x < 2),
    countIf(x > 1 AND x <= 2),
    countIf(f > 1 AND f < 2),
    countIf(dec > 1 AND dec < 2),
    countIf(dt64 > '2020-01-01 00:00:01' AND dt64 < '2020-01-01 00:00:02'),
    countIf(e > 'b' AND e < 'd'),
    countIf(big > 1 AND big < 2),
    countIf(n > 1 AND n < 2),
    countIf(s > '1' AND s < '2'),
    countIf(x > 1 AND u < 2)
FROM t_empty_integer_range
SETTINGS optimize_redundant_comparisons = 1;
SELECT
    countIf(x > 1 AND x < 2),
    countIf(2 > x AND 1 < x),
    countIf(x < -1 AND x > -2),
    countIf(x > 1 AND id = 7 AND x < 2),
    countIf(u > 0 AND u < 1),
    countIf(i > -1 AND i < 0),
    countIf(u > 9223372036854775807 AND u < 9223372036854775808),
    countIf(b > 0 AND b < 1),
    countIf(d > '2020-01-01' AND d < '2020-01-02'),
    countIf(d32 > '2020-01-01' AND d32 < '2020-01-02'),
    countIf(dt > '2020-01-01 00:00:01' AND dt < '2020-01-01 00:00:02'),
    countIf(e > 'a' AND e < 'b'),
    countIf(x > 1 AND x < 3),
    countIf(x >= 1 AND x < 2),
    countIf(x > 1 AND x <= 2),
    countIf(f > 1 AND f < 2),
    countIf(dec > 1 AND dec < 2),
    countIf(dt64 > '2020-01-01 00:00:01' AND dt64 < '2020-01-01 00:00:02'),
    countIf(e > 'b' AND e < 'd'),
    countIf(big > 1 AND big < 2),
    countIf(n > 1 AND n < 2),
    countIf(s > '1' AND s < '2'),
    countIf(x > 1 AND u < 2)
FROM t_empty_integer_range
SETTINGS optimize_redundant_comparisons = 0;

DROP TABLE t_empty_integer_range;
