-- DISTINCT is removed from aggregate functions that ignore identical values: duplicates do not change the result.
SET enable_analyzer = 1;
-- The optimization under test, which CI may disable.
SET optimize_redundant_distinct_in_aggregate_functions = 1;

SELECT minDistinct(number % 5), maxDistinct(number % 5), MIN(DISTINCT number % 5), max(DISTINCT number % 5) FROM numbers(100);
SELECT minDistinctIf(number % 5, number > 50), maxIfDistinct(number % 5, number < 3) FROM numbers(100);
SELECT minDistinct(x), maxDistinct(x), toTypeName(minDistinct(x)) FROM (SELECT if(number % 3 = 0, NULL, number) AS x FROM numbers(10));
SELECT minDistinct(toLowCardinality(toString(number))), toTypeName(maxDistinct(toLowCardinality(toString(number)))) FROM numbers(10);
SELECT minDistinct(number) FROM numbers(0) SETTINGS aggregate_functions_null_for_empty = 1;
SELECT minDistinct(number), maxDistinct(number) FROM remote('127.0.0.{1,2}', numbers(10));
SELECT number, minDistinct(number) OVER (ORDER BY number DESC) FROM numbers(4) ORDER BY number;
SELECT uniqDistinct(number % 5), uniqExactDistinctIf(number % 5, number > 50), uniqCombinedDistinct(number % 5), anyDistinct(7), groupBitOrDistinct(number % 5), singleValueOrNullDistinct(3), arraySort(groupUniqArrayDistinct(number % 3)), uniqUpToDistinct(10)(number % 5) FROM numbers(100);

SELECT anyLastDistinct(x) OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM values('n UInt8, x UInt8', (1, 1), (2, 2), (3, 1));
SELECT singleValueOrNullDistinct(toFloat64('nan')), uniqUpToDistinct(10)(toFloat64('nan')) FROM numbers(2) SETTINGS max_threads = 1;
SELECT singleValueOrNullDistinct(number % 1 + 3) FROM remote('127.0.0.{1,2}', numbers(2)) SETTINGS prefer_localhost_replica = 0, max_threads = 1;

SELECT toTypeName(minDistinctState(number)), finalizeAggregation(maxDistinctState(number)) FROM numbers(10);
SELECT minDistinctMerge(s) FROM (SELECT minDistinctState(number) AS s FROM numbers(10));

DROP TABLE IF EXISTS t_min_max_distinct;
CREATE TABLE t_min_max_distinct (k UInt64, x UInt64, PROJECTION p (SELECT k, minDistinct(x), maxDistinct(x) GROUP BY k)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_min_max_distinct SELECT number % 3, number FROM numbers(30);
SELECT k, minDistinct(x), maxDistinct(x), min(x), max(x) FROM t_min_max_distinct GROUP BY k ORDER BY k;
SELECT k, minDistinct(x), maxDistinct(x) FROM t_min_max_distinct GROUP BY k ORDER BY k SETTINGS optimize_redundant_distinct_in_aggregate_functions = 0, force_optimize_projection = 1;
DROP TABLE t_min_max_distinct;

SELECT trim(explain) FROM (EXPLAIN QUERY TREE SELECT minDistinct(number), MAX(DISTINCT number), maxIfDistinct(number, number > 1), minDistinctState(number) FROM numbers(3)) WHERE explain LIKE '%function_type: aggregate%';
SELECT trim(explain) FROM (EXPLAIN QUERY TREE SELECT uniq(DISTINCT number), uniqExactDistinctIf(number, number > 1), any(DISTINCT number), sum(DISTINCT number) FROM numbers(3)) WHERE explain LIKE '%function_type: aggregate%';
SELECT trim(explain) FROM (EXPLAIN QUERY TREE SELECT minDistinct(number) FROM numbers(3) SETTINGS optimize_redundant_distinct_in_aggregate_functions = 0) WHERE explain LIKE '%function_type: aggregate%';
-- A `LowCardinality` argument keeps `-Distinct`, which adds each used dictionary value once instead of a full copy of the column.
SELECT trim(explain) FROM (EXPLAIN QUERY TREE SELECT minDistinct(x), anyDistinct(x) FROM (SELECT toLowCardinality(toString(number)) AS x FROM numbers(3))) WHERE explain LIKE '%function_type: aggregate%';
