-- `floor(x) = 3` holds for `x` from 3 to 4: this interval is the preimage of 3. It is used to simplify a filter that
-- has a comparison of `floor` of a floating-point expression with a constant and comparisons of the expression itself:
-- a contradiction is `false`, and a comparison that follows from the other ones is removed.
-- The comparison of `floor` is never replaced by a range of the expression, which is slower to calculate.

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

SELECT '-- a contradiction';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE f >= 4 AND 3 = floor(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f >= -2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f >= 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f > 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f < 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f = 2.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5 AND f < 3.25) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f <= 3 AND f != 3) WHERE explain LIKE 'WHERE%';
SELECT '-- a constant that is not an integer: no value has such a floor';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE i = 1 AND 3.5 = floor(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f >= 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f < -2) WHERE explain LIKE 'WHERE%';
SELECT '-- a comparison of the expression that follows from the comparison of `floor` is removed';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3 AND i = 1 AND f < 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE f <= 4 AND 3.5 > floor(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f > 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 3) WHERE explain LIKE 'WHERE%';
SELECT '-- a comparison of `floor` that follows from the comparisons of the expression is removed, and stays as a hint for the indexes';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f >= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.25 AND i = 1 AND f < 3.75) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f < 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f >= 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND floor(f) >= 0 AND f = 1.5) WHERE explain LIKE 'WHERE%';
SELECT '-- Float32, Nullable, an expression';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 8) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20) WHERE explain LIKE 'WHERE%';
SELECT '-- PREWHERE, a subquery';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'PREWHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 2) WHERE explain LIKE 'PREWHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g < 5) WHERE floor(f) = 1 AND f > 10) WHERE explain LIKE '%WHERE%';

SELECT '-- kept: alone, the ranges overlap, a condition on another expression, a disjunction, `!=` (it is true for a NaN),';
SELECT '-- a non-deterministic expression, a second argument, another rounding function, an integer,';
SELECT '-- constants above 2^53, a filter after aggregation';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f < 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND g > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND (f > 10 OR i = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE (floor(f) = 3 AND f > 10) OR i = 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) != 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(rand() / 1000000) = 3 AND rand() / 1000000 > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f, 1) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE ceil(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(i) = 3 AND i > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 9007199254740993 AND f < 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f < 9007199254740993) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT f, count() FROM t_floor_preimage GROUP BY f HAVING floor(f) = 3 AND f > 10) WHERE explain LIKE 'HAVING%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 2 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT '-- the functions of dates have their own setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 SETTINGS optimize_numeric_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_floor_preimage WHERE toYear(d) = 2021 AND floor(f) = 3 AND f >= 2 SETTINGS optimize_time_filter_with_preimage = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- an index on `floor(f)` is used through the hint';
SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f = 3.5 SETTINGS force_data_skipping_indices = 'floor_f';
SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f = 3.5 SETTINGS force_data_skipping_indices = 'floor_f', optimize_numeric_filter_with_preimage = 0;

SELECT '-- the rows are the same with and without the optimization, also for NaN, inf and NULL';
SELECT
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3),
    (SELECT count() FROM t_floor_preimage WHERE f >= 4 AND 3 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f >= -2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f >= 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f > 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f < 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f = 2.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5 AND f < 3.25),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f <= 3 AND f != 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE i = 1 AND 3.5 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f < -2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3 AND i = 1 AND f < 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 7),
    (SELECT count() FROM t_floor_preimage WHERE f <= 4 AND 3.5 > floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f > 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f >= 5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.25 AND i = 1 AND f < 3.75),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f < 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND floor(f) >= 0 AND f = 1.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 8),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f < 5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f < 1e300),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f > -1e300),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 1e300 AND f > 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -1e300 AND f < 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f != inf),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != -inf),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 0 AND f <= 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 0 AND f >= -0.),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) > 3 AND n >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) <= 3 AND n != 50.5),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g < 5) WHERE floor(f) = 1 AND f > 10)
SETTINGS optimize_numeric_filter_with_preimage = 1;
SELECT
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND i = 1 AND f < 3),
    (SELECT count() FROM t_floor_preimage WHERE f >= 4 AND 3 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = -3 AND f >= -2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f >= 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f > 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f < 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f = 2.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5 AND f < 3.25),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f <= 3 AND f != 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE i = 1 AND 3.5 = floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE 3.5 > floor(f) AND f >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= -2.5 AND f < -2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3 AND i = 1 AND f < 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 7),
    (SELECT count() FROM t_floor_preimage WHERE f <= 4 AND 3.5 > floor(f)),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f > 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f >= 5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.25 AND i = 1 AND f < 3.75),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f < 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 3 AND f >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND floor(f) >= 0 AND f = 1.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(g) = 3 AND g = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n > 10),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n >= 2),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) = 3 AND n = 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g < 8),
    (SELECT count() FROM t_floor_preimage WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 3 AND f != 3.5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f < 5),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) <= 3 AND f < 1e300),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f > -1e300),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) > 1e300 AND f > 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < -1e300 AND f < 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) >= 3 AND f != inf),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) < 3 AND f != -inf),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 0 AND f <= 0),
    (SELECT count() FROM t_floor_preimage WHERE floor(f) = 0 AND f >= -0.),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) > 3 AND n >= 4),
    (SELECT count() FROM t_floor_preimage WHERE floor(n) <= 3 AND n != 50.5),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_floor_preimage PREWHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM (SELECT * FROM t_floor_preimage WHERE floor(g) < 3 AND g < 5) WHERE floor(f) = 1 AND f > 10)
SETTINGS optimize_numeric_filter_with_preimage = 0;

DROP TABLE t_floor_preimage;
