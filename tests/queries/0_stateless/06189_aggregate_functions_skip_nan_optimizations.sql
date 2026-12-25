-- With `aggregate_functions_skip_nan`, the optimizations that answer an aggregate function without calculating it
-- over the rows, or rewrite it to another function, must not change the result:
-- https://github.com/ClickHouse/ClickHouse/issues/141658

SET aggregate_functions_skip_nan = 1, enable_lateral_join = 1, optimize_use_projections = 1;

DROP TABLE IF EXISTS t_skip_nan_opt;

-- The setting is enabled for the insert as well: the states of a projection must not depend on it.
CREATE TABLE t_skip_nan_opt
(
    id UInt32,
    k UInt8,
    x Float64,
    n Nullable(Float64),
    PROJECTION p (SELECT k, sum(x), count(x), max(x) GROUP BY k)
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;

-- Every fifth value is NaN, and every seventh value of `n` is NULL.
INSERT INTO t_skip_nan_opt SELECT number, number % 3, if(number % 5 = 0, nan, number), if(number % 7 = 0, NULL, if(number % 5 = 0, nan, number)) FROM numbers(100);

SELECT '-- count from the number of rows';
SELECT count(x) FROM t_skip_nan_opt;
SELECT count() FROM t_skip_nan_opt;
SELECT count(x), count(n), count() FROM t_skip_nan_opt;
SELECT count(x) FROM t_skip_nan_opt SETTINGS aggregate_functions_skip_nan = 0;
SELECT k, count(x) FROM t_skip_nan_opt GROUP BY k ORDER BY k;

SELECT '-- min, max and count from the statistics of the parts';
SELECT min(x), max(x), count(x) FROM t_skip_nan_opt;
SELECT min(x), max(x), count(x) FROM t_skip_nan_opt WHERE NOT ignore(x);
SELECT min(n), max(n), count(n) FROM t_skip_nan_opt;
SELECT sum(x), avg(x) FROM t_skip_nan_opt;
SELECT max(x) FROM t_skip_nan_opt;
SELECT uniqExact(x) FROM t_skip_nan_opt;

SELECT '-- count of a Nullable column from its null map';
SELECT count(n) FROM t_skip_nan_opt;
SELECT count(n) FROM t_skip_nan_opt SETTINGS aggregate_functions_skip_nan = 0;

SELECT '-- the projection is calculated with NaN values and is not used by the functions that skip them';
SELECT k, sum(x), count(x), max(x) FROM t_skip_nan_opt GROUP BY k ORDER BY k;
-- Parallel replicas can reject a projection for their own reasons.
SELECT k, sum(x), count(x), max(x) FROM t_skip_nan_opt GROUP BY k ORDER BY k SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0; -- { serverError PROJECTION_NOT_USED }
SELECT k, sum(x), count(x), max(x) FROM t_skip_nan_opt GROUP BY k ORDER BY k SETTINGS aggregate_functions_skip_nan = 0, force_optimize_projection = 1, enable_parallel_replicas = 0;

SELECT '-- the groups with the smallest count';
SELECT k, count(x) AS c FROM t_skip_nan_opt GROUP BY k ORDER BY c LIMIT 1;
SELECT k, uniqExact(x) AS c FROM t_skip_nan_opt GROUP BY k ORDER BY c LIMIT 1;
SELECT k, count(n) AS c FROM t_skip_nan_opt GROUP BY k ORDER BY c LIMIT 1;

SELECT '-- functions of the keys of GROUP BY';
SELECT x, min(x), max(x), any(x), anyLast(x), count(x), count() FROM t_skip_nan_opt WHERE id < 7 GROUP BY x ORDER BY x;

SELECT '-- uniq over distinct values';
SELECT uniqExact(x) FROM (SELECT DISTINCT x FROM t_skip_nan_opt);
SELECT uniqExact(x) FROM (SELECT x FROM t_skip_nan_opt GROUP BY x);
SELECT uniqExact(x) FROM (SELECT DISTINCT x FROM t_skip_nan_opt) SETTINGS aggregate_functions_skip_nan = 0;

SELECT '-- uniq of injective functions';
SELECT uniqExact(x), uniqExact(toString(x)), uniqExact(tuple(x)), uniqExact(negate(x)), uniqExact(toString(id)) FROM t_skip_nan_opt;

SELECT '-- arithmetic operations with constants';
-- The first row is calculated without the optimization, and the second one must be the same.
SELECT sum(x * 2), min(x + 1), max(1 - x), avg(x / 2), sum(x + 1), sum(x + inf), min(x + inf), max(x - inf), min(x + nan), sum(nan + x)
FROM values('x Float64', 1, inf, -inf, nan, 3) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT sum(x * 2), min(x + 1), max(1 - x), avg(x / 2), sum(x + 1), sum(x + inf), min(x + inf), max(x - inf), min(x + nan), sum(nan + x)
FROM values('x Float64', 1, inf, -inf, nan, 3) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
-- If every value of a group is NaN, the result is the default value of the function, and the operation is not applied to it.
SELECT k, min(x + 1), max(1 - x), sum(x * -2), min(x * -2), avg(x + 1) FROM values('k UInt8, x Float64', (1, nan), (2, 5)) GROUP BY k ORDER BY k
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT k, min(x + 1), max(1 - x), sum(x * -2), min(x * -2), avg(x + 1) FROM values('k UInt8, x Float64', (1, nan), (2, 5)) GROUP BY k ORDER BY k
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
-- `sum(c - x)` is not rewritten to `c * count(x) - sum(x)`: if every value of a group is NaN, it is -0 instead of 0.
SELECT k, 1 / sum(-1.0 - x), 1 / sum(x + -1.0) FROM values('k UInt8, x Float64', (1, nan), (2, 5)) GROUP BY k ORDER BY k
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT k, 1 / sum(-1.0 - x), 1 / sum(x + -1.0) FROM values('k UInt8, x Float64', (1, nan), (2, 5)) GROUP BY k ORDER BY k
SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;

SELECT '-- functions with if';
SELECT sum(if(id % 2 = 0, x, 0)), avg(if(id % 2 = 0, x, NULL)), count(if(id % 2 = 0, x, NULL)), sumIf(x, id % 2 = 0), countIf(x, id % 2 = 0)
FROM t_skip_nan_opt SETTINGS optimize_rewrite_aggregate_function_with_if = 0;
SELECT sum(if(id % 2 = 0, x, 0)), avg(if(id % 2 = 0, x, NULL)), count(if(id % 2 = 0, x, NULL)), sumIf(x, id % 2 = 0), countIf(x, id % 2 = 0)
FROM t_skip_nan_opt SETTINGS optimize_rewrite_aggregate_function_with_if = 1;

SELECT '-- sum, count and avg of the same argument';
SELECT sum(x), count(x), avg(x) FROM t_skip_nan_opt WHERE k = 1 SETTINGS optimize_syntax_fuse_functions = 0;
SELECT sum(x), count(x), avg(x) FROM t_skip_nan_opt WHERE k = 1 SETTINGS optimize_syntax_fuse_functions = 1;

SELECT '-- correlated subqueries';
SELECT k, (SELECT sum(x) FROM t_skip_nan_opt AS i WHERE i.k = o.k) AS s, (SELECT count(x) FROM t_skip_nan_opt AS i WHERE i.k = o.k) AS c
FROM (SELECT DISTINCT k FROM t_skip_nan_opt) AS o ORDER BY k;

SELECT o.k, s.*
FROM (SELECT number AS k FROM numbers(4)) AS o
LEFT JOIN LATERAL (SELECT sum(x) AS s, count(x) AS c, max(x) AS m, count() AS rows FROM t_skip_nan_opt AS i WHERE i.k = o.k) AS s ON true
ORDER BY o.k;

SELECT '-- totals, rollup';
SELECT k, sum(x), count(x) FROM t_skip_nan_opt GROUP BY k WITH TOTALS ORDER BY k;
SELECT k, sum(x), count(x) FROM t_skip_nan_opt GROUP BY k WITH ROLLUP ORDER BY k;

SELECT '-- -OrNull of only NaN values';
SELECT sumOrNull(x), avgOrNull(x), minOrNull(x), maxOrNull(x) FROM values('x Float64', nan)
SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
SELECT sumOrNull(x), avgOrNull(x), minOrNull(x), maxOrNull(x) FROM values('x Float64', nan)
SETTINGS optimize_rewrite_aggregate_function_or_null = 1;
SELECT k, sumOrNull(x), avgOrNull(x), minOrNull(x), maxOrNull(x) FROM values('k UInt8, x Float64', (1, nan), (2, 5)) GROUP BY k ORDER BY k
SETTINGS optimize_rewrite_aggregate_function_or_null = 1;

DROP TABLE t_skip_nan_opt;
