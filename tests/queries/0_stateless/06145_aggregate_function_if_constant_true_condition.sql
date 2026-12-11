-- An aggregate function with the -If combinator and a constant true condition is rewritten into the function without it,
-- so the rewrites of the function without -If apply too.

SET enable_analyzer = 1;
SET max_threads = 1;
-- The rewrites that apply to the function without -If.
SET optimize_normalize_count_variants = 1, optimize_aggregators_of_group_by_keys = 1;

DROP TABLE IF EXISTS t_if_constant_condition;
CREATE TABLE t_if_constant_condition (k UInt64, s LowCardinality(String), n Nullable(Int64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_if_constant_condition SELECT number % 3, toString(number % 5), if(number % 2, NULL, number) FROM numbers(20);

SELECT 'rewritten';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT uniqExactIf(s, 1), uniqExactIf(s, true), uniqExactIf(s, 1 = 1), countIf(1), sumIf(1, 1), countIfDistinct(s, 1), sumIf(n, 1),
    first_value_respect_nullsIf(n, 1)
FROM t_if_constant_condition;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT k, maxIf(k, 1) FROM t_if_constant_condition GROUP BY k;

SELECT 'not rewritten';
EXPLAIN SYNTAX run_query_tree_passes = 1
SELECT uniqExactIf(s, 0), uniqExactIf(s, NULL), uniqExactIf(s, k = 1) FROM t_if_constant_condition;
-- The result type of the function without -If is different.
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT simpleLinearRegressionIf(n, k, 1) FROM t_if_constant_condition;
-- The function without -If returns a type with `Nullable` in a different place.
SELECT toTypeName(maxSimpleStateIf(n, 1)), toTypeName(countStateIf(n, 1)) FROM t_if_constant_condition;
SELECT toTypeName(maxSimpleStateIf(n, k >= 0)), toTypeName(countStateIf(n, k >= 0)) FROM t_if_constant_condition;

SELECT 'results';
SELECT uniqExactIf(s, 1), uniqExactIf(s, true), uniqExactIf(s, 1 = 1), countIf(1), sumIf(1, 1), countIfDistinct(s, 1), sumIf(n, 1)
FROM t_if_constant_condition;
SELECT uniqExactIf(s, 0), uniqExactIf(s, NULL), uniqExactIf(s, k = 1) FROM t_if_constant_condition;
SELECT first_value_respect_nullsIf(n, 1), first_value_respect_nulls(n) FROM (SELECT n FROM t_if_constant_condition ORDER BY n NULLS FIRST);
SELECT k, maxIf(k, 1) FROM t_if_constant_condition GROUP BY k ORDER BY k;
-- `countDistinct` is `count_distinct_implementation`, which `countDistinctIf` is not with this setting disabled.
SELECT countDistinctIf(number, 1) FROM numbers(1000)
SETTINGS count_distinct_implementation = 'uniqHLL12', rewrite_count_distinct_if_with_count_distinct_implementation = 0;
SELECT countDistinctIf(number, 1) FROM remote('127.0.0.{1,2}', numbers(3))
SETTINGS serialize_query_plan = 0, rewrite_count_distinct_if_with_count_distinct_implementation = 0;

DROP TABLE t_if_constant_condition;

SELECT 'projection';
DROP TABLE IF EXISTS t_if_constant_condition_projection;
CREATE TABLE t_if_constant_condition_projection (k UInt64, x UInt64, PROJECTION p (SELECT k, sum(x) GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_if_constant_condition_projection SELECT number % 3, number FROM numbers(30);
SELECT k, sumIf(x, 1) FROM t_if_constant_condition_projection GROUP BY k ORDER BY k SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_if_constant_condition_projection;

SELECT 'large constant';
SELECT uniqExact(arrayResize([toUInt8(0)], 1000001)), countIf(arrayResize([toUInt8(0)], 1000001), 1), count(arrayResize([toUInt8(0)], 1000001));

SELECT 'user defined function';
-- A user defined function is resolved before the aggregate function of the same name, as the shards do.
DROP FUNCTION IF EXISTS avgArrayOrDefault;
CREATE FUNCTION avgArrayOrDefault AS x -> length(x) + 7;
EXPLAIN SYNTAX run_query_tree_passes = 1 SELECT avgArrayOrDefaultIf([number], 1) FROM numbers(3);
DROP FUNCTION avgArrayOrDefault;

SELECT 'if keeps the type';
SELECT if(0, x, b) AS integer_condition, if(false, x, b) AS bool_condition, if(materialize(false), x, b) AS column_condition
FROM values('b Bool, x UInt8', (true, 23)) FORMAT JSONEachRow;
