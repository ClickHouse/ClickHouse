-- `sumOrNull`, `avgOrNull`, `minOrNull` and `maxOrNull` are rewritten to the plain functions, so that they are
-- answered from projections and statistics like the plain functions, instead of reading the table.
-- https://github.com/ClickHouse/ClickHouse/issues/142376

SET enable_analyzer = 1, optimize_rewrite_aggregate_function_or_null = 1;
-- The test checks the plans of reading, and with `aggregate_functions_null_for_empty` the rewrite is not done
-- for a query that can be sent to a parallel replica.
SET enable_parallel_replicas = 0;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SET optimize_syntax_fuse_functions = 0, optimize_arithmetic_operations_in_aggregate_functions = 1;
SET optimize_aggregation_in_order = 0, force_aggregation_in_order = 0;
SET aggregate_functions_null_for_empty = 0;
-- `sum` is answered from the `basic` statistics of the data parts.
SET materialize_statistics_on_insert = 1;

DROP TABLE IF EXISTS t_or_null;
DROP TABLE IF EXISTS t_or_null_empty;
DROP TABLE IF EXISTS t_or_null_normal;
DROP TABLE IF EXISTS t_or_null_stored;

CREATE TABLE t_or_null
(
    k UInt32, g UInt8, d Date, x Int64, n Nullable(Int64), s String, a Array(UInt8),
    PROJECTION p (SELECT g, sum(x), max(s), count() GROUP BY g)
)
ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k SETTINGS auto_statistics_types = 'basic';

INSERT INTO t_or_null SELECT number, number % 3, toDate('2026-01-01') + number % 28, number - 10,
    if(number % 3 = 0, NULL, number), toString(number), [number % 5] FROM numbers(1000);

CREATE TABLE t_or_null_empty AS t_or_null;

SELECT '-- the rewrite';
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s) AS m FROM t_or_null);
-- For a `Nullable` argument the plain function already returns NULL if there was no value.
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sumOrNull(n), avgOrNull(n), minOrNull(n), maxOrNull(n) FROM t_or_null);
-- `avg` of no rows gives the default value for a date and is rewritten, it gives `nan` for a float and is not.
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT avgOrNull(d), avgOrNull(x) FROM t_or_null);
-- The rewrite is done after the passes that move arithmetic out of the plain functions: the argument stays as it is.
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sumOrNull(x + 1), minOrNull(x + 1), sum(x + 1) FROM t_or_null);
-- Not rewritten: a type that cannot be `Nullable`, another combinator, another function, a window function.
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT minOrNull(a), sumOrNullIf(x, k > 5), uniqOrNull(x) FROM t_or_null);
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sumOrNull(x) OVER () FROM t_or_null);
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sumOrNull(x) FROM t_or_null SETTINGS optimize_rewrite_aggregate_function_or_null = 0);

SELECT '-- the values are the same with and without the rewrite';
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n), minOrNull(a), toTypeName(sumOrNull(x)), toTypeName(avgOrNull(x)), toTypeName(minOrNull(d)), toTypeName(maxOrNull(s)), toTypeName(sumOrNull(n)) FROM t_or_null;
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n), minOrNull(a), toTypeName(sumOrNull(x)), toTypeName(avgOrNull(x)), toTypeName(minOrNull(d)), toTypeName(maxOrNull(s)), toTypeName(sumOrNull(n)) FROM t_or_null SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n), minOrNull(a), toTypeName(sumOrNull(x)) FROM t_or_null_empty;
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n), minOrNull(a), toTypeName(sumOrNull(x)) FROM t_or_null_empty SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
-- No row passes the filter; all values of `n` that pass the filter are NULL.
SELECT sumOrNull(x), maxOrNull(s), sumOrNull(n) FROM t_or_null WHERE k > 1000000;
SELECT sumOrNull(x), maxOrNull(s), sumOrNull(n) FROM t_or_null WHERE k > 1000000 SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
SELECT sumOrNull(x), sumOrNull(n), maxOrNull(n) FROM t_or_null WHERE k % 3 = 0;
SELECT sumOrNull(x), sumOrNull(n), maxOrNull(n) FROM t_or_null WHERE k % 3 = 0 SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
SELECT g, sumOrNull(x), maxOrNull(s), minOrNull(n) FROM t_or_null GROUP BY g ORDER BY g;
SELECT g, sumOrNull(x), maxOrNull(s), minOrNull(n) FROM t_or_null GROUP BY g ORDER BY g SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
SELECT g, sumOrNull(x), minOrNull(d) FROM t_or_null_empty GROUP BY g WITH TOTALS;
SELECT g, sumOrNull(x), minOrNull(d) FROM t_or_null_empty GROUP BY g WITH TOTALS SETTINGS optimize_rewrite_aggregate_function_or_null = 0;

SELECT '-- the table is not read';
SELECT countIf(explain LIKE '%ReadFromMergeTree (' || currentDatabase() || '.t_or_null)%') FROM (EXPLAIN SELECT sumOrNull(x), avgOrNull(x) FROM t_or_null);
SELECT countIf(explain LIKE '%ReadFromMergeTree (' || currentDatabase() || '.t_or_null)%') FROM (EXPLAIN SELECT sumOrNull(x), avgOrNull(x) FROM t_or_null SETTINGS optimize_rewrite_aggregate_function_or_null = 0);
SELECT countIf(explain LIKE '%ReadFromMergeTree (' || currentDatabase() || '.t_or_null)%') FROM (EXPLAIN SELECT sumOrNull(x) FROM t_or_null);
SELECT countIf(explain LIKE '%_minmax_count_projection%') FROM (EXPLAIN SELECT minOrNull(d), maxOrNull(d) FROM t_or_null);
SELECT countIf(explain LIKE '%_minmax_count_projection%') FROM (EXPLAIN SELECT minOrNull(d), maxOrNull(d) FROM t_or_null SETTINGS optimize_rewrite_aggregate_function_or_null = 0);
-- An aggregate projection has to calculate `count` to be used for the rewritten functions.
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') FROM (EXPLAIN SELECT g, sumOrNull(x), maxOrNull(s) FROM t_or_null GROUP BY g);
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') FROM (EXPLAIN SELECT g, sumOrNull(x), maxOrNull(s) FROM t_or_null GROUP BY g SETTINGS optimize_rewrite_aggregate_function_or_null = 0);

-- Arithmetic that overflows, or that has another type outside of the function, gives the same result.
SELECT minOrNull(x + 1), maxOrNull(x + 1) FROM (SELECT arrayJoin([9223372036854775807, 0])::Int64 AS x);
SELECT avgOrNull(x + 1) FROM (SELECT 18446744073709551615::UInt64 AS x);
SELECT avgOrNull(number * toInt128(2)) FROM numbers(3);

-- A projection with the `-OrNull` function answers that function only, so the function stays as it is.
CREATE TABLE t_or_null_stored (k UInt32, g UInt8, x Int64, PROJECTION p (SELECT g, sumOrNull(x) GROUP BY g))
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_or_null_stored SELECT number, number % 3, number FROM numbers(1000);
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT g, sumOrNull(x), maxOrNull(x) FROM t_or_null_stored GROUP BY g);
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') FROM (EXPLAIN SELECT g, sumOrNull(x) FROM t_or_null_stored GROUP BY g);
SELECT g, sumOrNull(x) FROM t_or_null_stored GROUP BY g ORDER BY g;

SELECT '-- over other servers';
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null);
SELECT sumOrNull(x), avgOrNull(x), minOrNull(d), maxOrNull(s), sumOrNull(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null_empty);
SELECT g, sumOrNull(x), minOrNull(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null) GROUP BY g ORDER BY g;

SELECT '-- aggregate_functions_null_for_empty';
SET aggregate_functions_null_for_empty = 1;

-- The setting turns the plain functions into the `-OrNull` form, and the rewrite turns them back.
SELECT replaceAll(explain, currentDatabase() || '.', '') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1, oneline = 1
    SELECT sum(x), min(n), count() FROM t_or_null);
SELECT sum(x), avg(x), min(d), max(s), sum(n), count(), toTypeName(sum(x)), toTypeName(count()) FROM t_or_null;
SELECT sum(x), avg(x), min(d), max(s), sum(n), count(), toTypeName(sum(x)), toTypeName(count()) FROM t_or_null_empty;
SELECT g, sum(x), max(s) FROM t_or_null GROUP BY g ORDER BY g;

-- Projections are used with the setting: https://github.com/ClickHouse/ClickHouse/issues/77225
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%') FROM (EXPLAIN SELECT g, sum(x), max(s) FROM t_or_null GROUP BY g);
SELECT countIf(explain LIKE '%_minmax_count_projection%') FROM (EXPLAIN SELECT min(d), max(d), count() FROM t_or_null);

CREATE TABLE t_or_null_normal (k UInt32, x UInt32, PROJECTION by_x (SELECT * ORDER BY x))
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_or_null_normal SELECT number, 10000 - number FROM numbers(10000);
SELECT countIf(explain LIKE '%ReadFromMergeTree (by_x)%') FROM (EXPLAIN SELECT k FROM t_or_null_normal WHERE x = 5);
SELECT k FROM t_or_null_normal WHERE x = 5;

-- A shard analyzes the text of the query again, where the setting would turn the plain function into the `-OrNull`
-- form once more, so the rewrite is not done for a query that reads from other servers.
SELECT countIf(explain LIKE '%sumOrNull(%') FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT sum(x) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null));
SELECT sum(x), avg(x), min(d), max(s), sum(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null);
SELECT sum(x), avg(x), min(d), max(s), sum(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null_empty);
SELECT g, sum(x), min(n) FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null) GROUP BY g ORDER BY g;
SELECT count() FROM remote('127.0.0.{1,2}', currentDatabase(), t_or_null) WHERE k IN (SELECT max(k) FROM t_or_null);

-- The same for a parallel replica, also if only a subquery has parallel replicas enabled.
SELECT * FROM
(
    SELECT sum(x * x) AS s FROM t_or_null
    SETTINGS enable_parallel_replicas = 2, max_parallel_replicas = 2, parallel_replicas_for_non_replicated_merge_tree = 1,
        cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
        parallel_replicas_local_plan = 0, automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 0
)
SETTINGS enable_parallel_replicas = 0;

SELECT '-- a function of the NULL of no rows does not throw';
SELECT CAST(avgOrNull(x) AS Nullable(Int32)), toInt64(avgOrNull(x)), toDate(avgOrNull(x)), CAST(sumOrNull(x) AS Nullable(UInt8)) FROM t_or_null_empty;
SELECT CAST(avgOrNull(x) AS Nullable(Int32)), toInt64(avgOrNull(x)), toDate(avgOrNull(x)), CAST(sumOrNull(x) AS Nullable(UInt8)) FROM t_or_null_empty SETTINGS optimize_rewrite_aggregate_function_or_null = 0;
-- The query of the SQLLogic test, with the settings of its runner.
SELECT - CAST(avg(x) AS INTEGER) + 12 FROM t_or_null WHERE k > 1000000 SETTINGS cast_keep_nullable = 1;
SELECT g, CAST(avg(x) AS INTEGER) FROM t_or_null_empty GROUP BY g WITH TOTALS SETTINGS cast_keep_nullable = 1;

DROP TABLE t_or_null;
DROP TABLE t_or_null_empty;
DROP TABLE t_or_null_normal;
DROP TABLE t_or_null_stored;
