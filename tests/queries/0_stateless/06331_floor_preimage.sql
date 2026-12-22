-- A comparison of `floor` of a floating-point expression with a constant is replaced by comparisons of the expression:
-- the values with `floor(x) = 3` are the interval from 3 to 4, the preimage of 3.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_time_filter_with_preimage = 1;

DROP TABLE IF EXISTS t_floor_preimage;
CREATE TABLE t_floor_preimage (id UInt32, f Float64, g Float32, n Nullable(Float64), i Int32, d Date) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_floor_preimage SELECT
    number,
    if(number % 97 = 0, nan, if(number % 89 = 0, inf, if(number % 83 = 0, -inf, (number % 2000) / 10 - 100))),
    (number % 2000) / 10 - 100,
    if(number % 5 = 0, NULL, (number % 2000) / 10 - 100),
    number % 100,
    toDate('2020-01-01') + number % 2000
FROM numbers(10000);

SELECT '-- every comparison but `!=`';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE 3 = floor(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = -3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) < 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) > 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3) WHERE explain LIKE 'WHERE%';
SELECT '-- a constant that is not an integer: no value has such a floor';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5) WHERE explain LIKE 'WHERE%';
SELECT '-- Float32, Nullable, an expression';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(g) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(n) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7) WHERE explain LIKE 'WHERE%';
SELECT '-- the comparisons join the conjunction around them, where a contradiction and a redundant bound are found';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3.5) WHERE explain LIKE 'WHERE%';

SELECT '-- kept: `!=` is true for a NaN, a non-deterministic argument would be written twice, a second argument,';
SELECT '-- another rounding function, an integer, a constant above 2^53, a GROUP BY key that is read after aggregation';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) != 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(rand() / 1000000) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f, 1) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE ceil(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(i) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 9007199254740993) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT floor(f) AS k, count() FROM t_floor_preimage GROUP BY k HAVING k = 3) WHERE explain LIKE 'HAVING%';
SELECT floor(f) AS k, count() FROM t_floor_preimage GROUP BY k HAVING k = 3;
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT '-- the functions of dates have their own setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 AND floor(f) = 3 SETTINGS optimize_time_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- the values are the same with and without the optimization, also for NaN, inf and NULL';
SELECT
    countIf(floor(f) = 3), countIf(floor(f) = -3), countIf(floor(f) = 0), countIf(floor(f) < 3), countIf(floor(f) <= 3), countIf(floor(f) > 3), countIf(floor(f) >= 3),
    countIf(floor(f) = 3.5), countIf(3.5 > floor(f)), countIf(floor(f) < -2.5), countIf(floor(f) >= -2.5), countIf(floor(f) > 1e300), countIf(floor(f) < -1e300),
    countIf(floor(g) = 3), countIf(floor(n) = 3), countIf((floor(n) = 3) IS NULL), countIf(floor(n) > 3), countIf(floor(f / 2 + g) > 7),
    countIf(floor(f) = 3 AND f > 10), countIf(floor(f) = 3 AND i = 1 AND f < 3.5), countIf(floor(f) != 3),
    groupUniqArray(toTypeName(floor(f) = 3)), groupUniqArray(toTypeName(floor(n) = 3)), groupUniqArray(toTypeName(floor(n) > 3))
FROM t_floor_preimage
SETTINGS optimize_numeric_filter_with_preimage = 1;
SELECT
    countIf(floor(f) = 3), countIf(floor(f) = -3), countIf(floor(f) = 0), countIf(floor(f) < 3), countIf(floor(f) <= 3), countIf(floor(f) > 3), countIf(floor(f) >= 3),
    countIf(floor(f) = 3.5), countIf(3.5 > floor(f)), countIf(floor(f) < -2.5), countIf(floor(f) >= -2.5), countIf(floor(f) > 1e300), countIf(floor(f) < -1e300),
    countIf(floor(g) = 3), countIf(floor(n) = 3), countIf((floor(n) = 3) IS NULL), countIf(floor(n) > 3), countIf(floor(f / 2 + g) > 7),
    countIf(floor(f) = 3 AND f > 10), countIf(floor(f) = 3 AND i = 1 AND f < 3.5), countIf(floor(f) != 3),
    groupUniqArray(toTypeName(floor(f) = 3)), groupUniqArray(toTypeName(floor(n) = 3)), groupUniqArray(toTypeName(floor(n) > 3))
FROM t_floor_preimage
SETTINGS optimize_numeric_filter_with_preimage = 0;

DROP TABLE t_floor_preimage;
