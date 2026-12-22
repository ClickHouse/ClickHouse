-- A comparison of `floor` of a floating-point expression with a constant is replaced by comparisons of the expression
-- in a filter that has another comparison of the expression with a constant. The values with `floor(x) = 3` are
-- the interval from 3 to 4, the preimage of 3, and the interval is combined with the other conditions on `x`.
-- The comparison that is replaced stays as a hint for the indexes on `floor(x)`.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_time_filter_with_preimage = 1;

DROP TABLE IF EXISTS t_floor_preimage;
CREATE TABLE t_floor_preimage
(
    id UInt32, f Float64, g Float32, n Nullable(Float64), i Int32, d Date,
    INDEX floor_f floor(f) TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_floor_preimage SELECT
    number,
    if(number % 97 = 0, nan, if(number % 89 = 0, inf, if(number % 83 = 0, -inf, (number % 2000) / 10 - 100))),
    (number % 2000) / 10 - 100,
    if(number % 5 = 0, NULL, (number % 2000) / 10 - 100),
    number % 100,
    toDate('2020-01-01') + number % 2000
FROM numbers(10000);

SELECT '-- a contradiction and a redundant bound are found';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE f > 0 AND 3 = floor(f)) WHERE explain LIKE 'WHERE%';
SELECT '-- every comparison but `!=`';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f != -2.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 0.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f != 0.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f != 50.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f != 50.5) WHERE explain LIKE 'WHERE%';
SELECT '-- a constant that is not an integer: no value has such a floor';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5 AND f != 0.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f != 0.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f != 0.5) WHERE explain LIKE 'WHERE%';
SELECT '-- Float32, Nullable, an expression, PREWHERE, a subquery';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 3.5) WHERE explain LIKE 'PREWHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g >= 1) WHERE floor(f) = 1 AND f < 1.5) WHERE explain LIKE '%WHERE%';

SELECT '-- kept: alone, with a condition on another expression, in a disjunction, `!=` (it is true for a NaN),';
SELECT '-- a non-deterministic argument (it would be written twice), a second argument, another rounding function,';
SELECT '-- an integer, a constant above 2^53, a filter after aggregation';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND g > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND (f > 10 OR i = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE (floor(f) = 3 AND f > 10) OR i = 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) != 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(rand() / 1000000) = 3 AND rand() / 1000000 > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f, 1) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE ceil(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(i) = 3 AND i > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 9007199254740993 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT f, count() FROM t_floor_preimage GROUP BY f HAVING floor(f) = 3 AND f > 10) WHERE explain LIKE 'HAVING%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT '-- the functions of dates have their own setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 AND floor(f) = 3 AND f >= 3.5 SETTINGS optimize_time_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- an index on `floor(f)` is used through the hint';
SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5 SETTINGS force_data_skipping_indices = 'floor_f';
SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5 SETTINGS force_data_skipping_indices = 'floor_f', optimize_numeric_filter_with_preimage = 0;

SELECT '-- the rows are the same with and without the optimization, also for NaN, inf and NULL';
SELECT
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3.5),
    (SELECT count() FROM t_floor_preimage WHERE f > 0 AND 3 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f != -2.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -2.5 AND f != -50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 1e300 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -1e300 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) > 3 AND n != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 20),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g >= 1) WHERE floor(f) = 1 AND f < 1.5)
SETTINGS optimize_numeric_filter_with_preimage = 1;
SELECT
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3.5),
    (SELECT count() FROM t_floor_preimage WHERE f > 0 AND 3 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f != -2.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -2.5 AND f != -50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 1e300 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -1e300 AND f != 0.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) > 3 AND n != 50.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 20),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g >= 1) WHERE floor(f) = 1 AND f < 1.5)
SETTINGS optimize_numeric_filter_with_preimage = 0;

DROP TABLE t_floor_preimage;
