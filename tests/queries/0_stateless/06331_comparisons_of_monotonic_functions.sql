-- A function tells where it is monotonic, and the index analysis uses it. The same property is used to simplify a filter
-- that has a comparison of a function of a numeric expression with a constant and comparisons of the expression itself:
-- a contradiction is `false`, and the comparison of the function is replaced by a comparison of the expression that implies it.
-- Nothing else is changed, as a filter is calculated one operand after another: the comparison of the function is not replaced
-- by a range of the expression, and a comparison of the expression that follows from the one of the function stays in its place.

SET enable_analyzer = 1;
-- These change the form of the printed conditions and are randomized by the test runner.
SET optimize_extract_common_expressions = 1, optimize_and_compare_chain = 1, optimize_using_constraints = 0, optimize_time_filter_with_preimage = 1;
SET optimize_redundant_comparisons = 1, optimize_and_compare_chain_max_hash_work = 5000000;

DROP TABLE IF EXISTS t_monotonic_functions;
CREATE TABLE t_monotonic_functions
(
    id UInt32, f Float64, g Float32, n Nullable(Float64), i Int32, u UInt8, v UInt64, b Bool, dec Decimal(9, 2), d Date,
    INDEX floor_f floor(f) TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_monotonic_functions SELECT
    number,
    if(number % 97 = 0, nan, if(number % 89 = 0, inf, if(number % 83 = 0, -inf, if(number % 79 = 0, -0., (number % 2000) / 10 - 100)))),
    (number % 2000) / 10 - 100,
    if(number % 5 = 0, NULL, (number % 2000) / 10 - 100),
    number % 500,
    number % 256,
    if(number % 7 = 0, 18446744073709551615, number),
    number % 2,
    number / 10,
    toDate('2020-01-01') + number % 2000
FROM numbers(10000);

SELECT '-- a contradiction: no value of the function passes its comparison';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE ceil(f) = 3 AND i = 1 AND f < 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f >= 4 AND 3 = round(f)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE trunc(f) = -3 AND f >= -2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f > 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f, -1) = 30 AND f < 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE -i > 3 AND i > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0 AND f < 100) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) = 5 AND i < 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f + 1 < 3 AND f >= 5 AND f <= 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f / 2 > 100 AND f >= 5 AND f <= 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE sign(f) = -1 AND f > 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(v) = 3 AND v > 9007199254740993) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = inf) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f = 2.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND i = 1 AND f >= 4 AND f != 7) WHERE explain LIKE 'WHERE%';
SELECT '-- a function of a function';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f / 2) = 3 AND f >= 10 AND f <= 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(g / 2) = 7 AND g = 9) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE ceil(g / 2) >= 3 AND g = 9) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE round(intDiv(i, 10) + 1, -1) = 30 AND i >= 0 AND i < 100) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(round(f, 1) / 2) > 7 AND f >= 20) WHERE explain LIKE 'WHERE%';
SELECT '-- a comparison of the argument implies the comparison of the function: it takes its place, and the function stays as a hint for the indexes';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND i = 1 AND f >= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f < 4 AND floor(f) <= 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f < 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE -i < 5 AND i > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) < 5 AND i < 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE sign(f) >= 1 AND f > 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND i = 1 AND floor(f) >= 0 AND f = 1.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f >= 5 AND f >= 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND f = -inf) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE 3 <= trunc(f) AND 5 <= f) WHERE explain LIKE 'WHERE%';
SELECT '-- Float32, Nullable, integers, an expression';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(n) = 3 AND n > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(n) >= 3 AND n >= 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE intDiv(u, 10) = 30 AND u < 200) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE u + 1 > 300 AND u >= 5 AND u <= 250) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) = 7 AND f / 2 + g < 5) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a comparison of the argument that follows from the comparison of the function, as it can reject rows before';
SELECT '-- the function is calculated, and comparisons that imply the comparison of the function only together';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 2) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f >= 2 AND floor(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f != 7) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.25 AND f < 3.75) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: alone, the values overlap, an end of an interval that is excluded (the function has the same value on both sides of it),';
SELECT '-- a constant that the function never returns, a condition on another expression, a disjunction, `!=` (it is true for a NaN)';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f < 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) > 3 AND f < 4) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND g > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND (f > 10 OR i = 1)) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE (floor(f) = 3 AND f > 10) OR i = 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) != 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a function that does not tell that it is monotonic there (`-f` of a float with no upper end: a NaN is there for an index),';
SELECT '-- an argument that is not the first one,';
SELECT '-- a non-deterministic expression, types that are not plain numbers, a constant that is not a value of the type of the argument, a NaN';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f * 2 > 100 AND f >= 5 AND f <= 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE abs(f) < 2 AND f > 5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE f % 10 = 3 AND f > 100 AND f < 200) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE pow(2, i) > 100 AND i < 1) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(rand() / 1000000) = 3 AND rand() / 1000000 > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(b) = 3 AND b > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(dec) = 3 AND dec > 10) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 9007199254740993) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(i) = 3 AND i > 10.5) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > nan) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a function that does not tell that it cannot throw, as it would be calculated for a constant that no row may have;';
SELECT '-- and nothing is removed while another operand can throw, as it could then be calculated for other rows';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE factorial(u % 10) > 5 AND u % 10 = 100) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE toInt32(g) = 3 AND g > 10 AND g < 20) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE toUInt8(i) = 44 AND i = 300) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE roundToExp2(i) = 16 AND i > 100 AND i < 200) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND toInt32(g) = 1 AND f >= 5) WHERE explain LIKE 'WHERE%';
SELECT '-- kept: a scale that the rounding function does not accept: the query throws, when it is run';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f, 100000) = 3 AND f > 10) WHERE explain LIKE 'WHERE%';
SELECT '-- PREWHERE, a subquery, a filter after aggregation is kept';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions PREWHERE floor(f) = 3 AND f > 10) WHERE explain LIKE 'PREWHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions PREWHERE ceil(f) >= 3 AND f >= 5) WHERE explain LIKE 'PREWHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM (SELECT * FROM t_monotonic_functions WHERE round(g) < 3 AND g < 2) WHERE floor(f) = 1 AND f > 10) WHERE explain LIKE '%WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT f, count() FROM t_monotonic_functions GROUP BY f HAVING floor(f) = 3 AND f > 10) WHERE explain LIKE 'HAVING%';
SELECT '-- kept without the setting';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 10 SETTINGS optimize_comparisons_of_monotonic_functions = 0) WHERE explain LIKE 'WHERE%';
SELECT explain FROM (EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND f >= 5 SETTINGS optimize_comparisons_of_monotonic_functions = 0) WHERE explain LIKE 'WHERE%';

SELECT '-- an index on `floor(f)` is used through the hint';
-- A serialized query plan loses the argument of `indexHint`: https://github.com/ClickHouse/ClickHouse/issues/139473
SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = 3.5 SETTINGS force_data_skipping_indices = 'floor_f', parallel_replicas_plan_based = 0;
SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = 3.5 SETTINGS force_data_skipping_indices = 'floor_f', optimize_comparisons_of_monotonic_functions = 0;

SELECT '-- the rows are the same with and without the optimization, also for NaN, inf, -0 and NULL';
SELECT
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) = 3 AND i = 1 AND f < 2),
    (SELECT count() FROM t_monotonic_functions WHERE f >= 4 AND 3 = round(f)),
    (SELECT count() FROM t_monotonic_functions WHERE trunc(f) = -3 AND f >= -2),
    (SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f, -1) = 30 AND f < 10),
    (SELECT count() FROM t_monotonic_functions WHERE -i > 3 AND i > 0),
    (SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0 AND f < 100),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) = 5 AND i < 20),
    (SELECT count() FROM t_monotonic_functions WHERE f + 1 < 3 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE f / 2 > 100 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) = -1 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(v) = 3 AND v > 9007199254740993),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = inf),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f = 2.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND i = 1 AND f >= 4 AND f != 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2) = 3 AND f >= 10 AND f <= 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g / 2) = 7 AND g = 9),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(g / 2) >= 3 AND g = 9),
    (SELECT count() FROM t_monotonic_functions WHERE round(intDiv(i, 10) + 1, -1) = 30 AND i >= 0 AND i < 100),
    (SELECT count() FROM t_monotonic_functions WHERE floor(round(f, 1) / 2) > 7 AND f >= 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND i = 1 AND f >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE f < 4 AND floor(f) <= 4),
    (SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f < 1),
    (SELECT count() FROM t_monotonic_functions WHERE -i < 5 AND i > 0),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) < 5 AND i < 20),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) >= 1 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND i = 1 AND floor(f) >= 0 AND f = 1.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f >= 5 AND f >= 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND f = -inf),
    (SELECT count() FROM t_monotonic_functions WHERE 3 <= trunc(f) AND 5 <= f),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) = 3 AND n > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) >= 3 AND n >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(u, 10) = 30 AND u < 200),
    (SELECT count() FROM t_monotonic_functions WHERE u + 1 > 300 AND u >= 5 AND u <= 250),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) = 7 AND f / 2 + g < 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM t_monotonic_functions WHERE f >= 2 AND floor(f) = 3),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f != 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.25 AND f < 3.75),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f < 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) > 3 AND f < 4),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND g > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND (f > 10 OR i = 1)),
    (SELECT count() FROM t_monotonic_functions WHERE (floor(f) = 3 AND f > 10) OR i = 1),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) != 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions WHERE f * 2 > 100 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE abs(f) < 2 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE f % 10 = 3 AND f > 100 AND f < 200),
    (SELECT count() FROM t_monotonic_functions WHERE pow(2, i) > 100 AND i < 1),
    (SELECT count() FROM t_monotonic_functions WHERE floor(rand() / 1000000) = 3 AND rand() / 1000000 > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(b) = 3 AND b > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(dec) = 3 AND dec > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 9007199254740993),
    (SELECT count() FROM t_monotonic_functions WHERE floor(i) = 3 AND i > 10.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > nan),
    (SELECT count() FROM t_monotonic_functions WHERE factorial(u % 10) > 5 AND u % 10 = 100),
    (SELECT count() FROM t_monotonic_functions WHERE toInt32(g) = 3 AND g > 10 AND g < 20),
    (SELECT count() FROM t_monotonic_functions WHERE toUInt8(i) = 44 AND i = 300),
    (SELECT count() FROM t_monotonic_functions WHERE roundToExp2(i) = 16 AND i > 100 AND i < 200),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND toInt32(g) = 1 AND f >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) <= 3 AND f < 1e300),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f > -1e300),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) > 1e300 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < -1e300 AND f < 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f = inf),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f != inf),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) = 0 AND f <= 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 0 AND f = -0.),
    (SELECT count() FROM t_monotonic_functions WHERE round(f) = 0 AND f >= -0. AND f <= 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) > 3 AND n >= 4),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(n) <= 3 AND n < 2),
    (SELECT count() FROM t_monotonic_functions WHERE -n < 5 AND n > 0),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) >= 5 AND i >= 50),
    (SELECT count() FROM t_monotonic_functions WHERE i - 100 < 0 AND i >= 0 AND i <= 99),
    (SELECT count() FROM t_monotonic_functions WHERE toInt64(i) + 1 > 0 AND i >= 0 AND i <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE trunc(f) = 0 AND f > -1 AND f < 1),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) = 1 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE sign(n) = 0 AND n = 0),
    (SELECT count() FROM t_monotonic_functions PREWHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions PREWHERE ceil(f) >= 3 AND f >= 5),
    (SELECT count() FROM (SELECT * FROM t_monotonic_functions WHERE round(g) < 3 AND g < 2) WHERE floor(f) = 1 AND f > 10)
SETTINGS optimize_comparisons_of_monotonic_functions = 1;
SELECT
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) = 3 AND i = 1 AND f < 2),
    (SELECT count() FROM t_monotonic_functions WHERE f >= 4 AND 3 = round(f)),
    (SELECT count() FROM t_monotonic_functions WHERE trunc(f) = -3 AND f >= -2),
    (SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f, -1) = 30 AND f < 10),
    (SELECT count() FROM t_monotonic_functions WHERE -i > 3 AND i > 0),
    (SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0 AND f < 100),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) = 5 AND i < 20),
    (SELECT count() FROM t_monotonic_functions WHERE f + 1 < 3 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE f / 2 > 100 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) = -1 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(v) = 3 AND v > 9007199254740993),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = inf),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f = 2.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND i = 1 AND f >= 4 AND f != 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2) = 3 AND f >= 10 AND f <= 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g / 2) = 7 AND g = 9),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(g / 2) >= 3 AND g = 9),
    (SELECT count() FROM t_monotonic_functions WHERE round(intDiv(i, 10) + 1, -1) = 30 AND i >= 0 AND i < 100),
    (SELECT count() FROM t_monotonic_functions WHERE floor(round(f, 1) / 2) > 7 AND f >= 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND i = 1 AND f >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE f < 4 AND floor(f) <= 4),
    (SELECT count() FROM t_monotonic_functions WHERE round(f, 1) < 2 AND f < 1),
    (SELECT count() FROM t_monotonic_functions WHERE -i < 5 AND i > 0),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) < 5 AND i < 20),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) >= 1 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND i = 1 AND floor(f) >= 0 AND f = 1.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f >= 5 AND f >= 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < 3 AND f = -inf),
    (SELECT count() FROM t_monotonic_functions WHERE 3 <= trunc(f) AND 5 <= f),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(g) = 3 AND g = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) = 3 AND n > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) >= 3 AND n >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(u, 10) = 30 AND u < 200),
    (SELECT count() FROM t_monotonic_functions WHERE u + 1 > 300 AND u >= 5 AND u <= 250),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) > 7 AND f / 2 + g > 20),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f / 2 + g) = 7 AND f / 2 + g < 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 2),
    (SELECT count() FROM t_monotonic_functions WHERE f >= 2 AND floor(f) = 3),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f != 7),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.25 AND f < 3.75),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f >= 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f < 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) > 3 AND f < 4),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND g > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND (f > 10 OR i = 1)),
    (SELECT count() FROM t_monotonic_functions WHERE (floor(f) = 3 AND f > 10) OR i = 1),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) != 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions WHERE f * 2 > 100 AND f >= 5 AND f <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE abs(f) < 2 AND f > 5),
    (SELECT count() FROM t_monotonic_functions WHERE -f > 3 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE f % 10 = 3 AND f > 100 AND f < 200),
    (SELECT count() FROM t_monotonic_functions WHERE pow(2, i) > 100 AND i < 1),
    (SELECT count() FROM t_monotonic_functions WHERE floor(rand() / 1000000) = 3 AND rand() / 1000000 > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(b) = 3 AND b > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(dec) = 3 AND dec > 10),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > 9007199254740993),
    (SELECT count() FROM t_monotonic_functions WHERE floor(i) = 3 AND i > 10.5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 3 AND f > nan),
    (SELECT count() FROM t_monotonic_functions WHERE factorial(u % 10) > 5 AND u % 10 = 100),
    (SELECT count() FROM t_monotonic_functions WHERE toInt32(g) = 3 AND g > 10 AND g < 20),
    (SELECT count() FROM t_monotonic_functions WHERE toUInt8(i) = 44 AND i = 300),
    (SELECT count() FROM t_monotonic_functions WHERE roundToExp2(i) = 16 AND i > 100 AND i < 200),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) >= 3 AND toInt32(g) = 1 AND f >= 5),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) <= 3 AND f < 1e300),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f > -1e300),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) > 1e300 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) < -1e300 AND f < 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f = inf),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) >= 3 AND f != inf),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(f) = 0 AND f <= 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(f) = 0 AND f = -0.),
    (SELECT count() FROM t_monotonic_functions WHERE round(f) = 0 AND f >= -0. AND f <= 0),
    (SELECT count() FROM t_monotonic_functions WHERE floor(n) > 3 AND n >= 4),
    (SELECT count() FROM t_monotonic_functions WHERE ceil(n) <= 3 AND n < 2),
    (SELECT count() FROM t_monotonic_functions WHERE -n < 5 AND n > 0),
    (SELECT count() FROM t_monotonic_functions WHERE intDiv(i, 10) >= 5 AND i >= 50),
    (SELECT count() FROM t_monotonic_functions WHERE i - 100 < 0 AND i >= 0 AND i <= 99),
    (SELECT count() FROM t_monotonic_functions WHERE toInt64(i) + 1 > 0 AND i >= 0 AND i <= 10),
    (SELECT count() FROM t_monotonic_functions WHERE trunc(f) = 0 AND f > -1 AND f < 1),
    (SELECT count() FROM t_monotonic_functions WHERE sign(f) = 1 AND f > 0),
    (SELECT count() FROM t_monotonic_functions WHERE sign(n) = 0 AND n = 0),
    (SELECT count() FROM t_monotonic_functions PREWHERE floor(f) = 3 AND f > 10),
    (SELECT count() FROM t_monotonic_functions PREWHERE ceil(f) >= 3 AND f >= 5),
    (SELECT count() FROM (SELECT * FROM t_monotonic_functions WHERE round(g) < 3 AND g < 2) WHERE floor(f) = 1 AND f > 10)
SETTINGS optimize_comparisons_of_monotonic_functions = 0;

DROP TABLE t_monotonic_functions;
