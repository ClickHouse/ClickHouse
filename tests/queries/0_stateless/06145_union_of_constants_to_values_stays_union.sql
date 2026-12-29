-- A chain of `UNION ALL` / `UNION DISTINCT` of queries that select only literals, which is replaced by a single query
-- from the `values` table function (see `06140_union_of_constants_to_values`), is what a `UNION` is in every other respect:
-- the types of its columns, which of them are constants, and what is done for a `UNION` and not for a single query.

SET optimize_min_union_of_constants_chain_length = 3;

SELECT '-- The type of a UInt64 literal remembers whether the literal fits Int64, and the common type is found from the types of all the queries';
SELECT toString(x), toTypeName(x) FROM (SELECT 4294967296 AS x UNION ALL SELECT 18446744073709551615 UNION ALL SELECT -1) ORDER BY 1 SETTINGS use_variant_as_common_type = 1;
SELECT toString(x), toTypeName(x) FROM (SELECT 4294967296 AS x UNION ALL SELECT 18446744073709551615 UNION ALL SELECT -1) ORDER BY 1 SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT toString(x), toTypeName(x) FROM (SELECT [4294967296] AS x UNION ALL SELECT [18446744073709551615] UNION ALL SELECT [-1]) ORDER BY 1 SETTINGS use_variant_as_common_type = 1;
SELECT x, toTypeName(x) FROM (SELECT 4294967296 AS x UNION ALL SELECT 4294967297 UNION ALL SELECT -1) ORDER BY x;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 4294967296 AS x UNION ALL SELECT 4294967297 UNION ALL SELECT -1;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 18446744073709551615 AS x UNION ALL SELECT 4294967297 UNION ALL SELECT 4294967298;

SELECT '-- Not replaced: the common type remembers that the literals fit Int64, and the query around the chain depends on it';
SELECT [x, -1] AS a, toTypeName(a) FROM (SELECT 4294967296 AS x UNION ALL SELECT 4294967297 UNION ALL SELECT 4294967298) ORDER BY x;
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 4294967296 AS x UNION ALL SELECT 4294967297 UNION ALL SELECT 4294967298;

SELECT '-- A column of the same constants is a constant, as it is in UNION';
SELECT sleep(x) FROM (SELECT 0 AS x UNION ALL SELECT 0 UNION ALL SELECT 0);
SELECT sleepEachRow(x), y FROM (SELECT 0 AS x, 1 AS y UNION ALL SELECT 0, 2 UNION ALL SELECT 0, 3) ORDER BY y;
SELECT isConstant(x), isConstant(y), isConstant(z), x, y, z FROM (SELECT 0 AS x, 1 AS y, 'a' AS z UNION ALL SELECT 0, 2, 'a' UNION ALL SELECT 0, 3, 'a') ORDER BY y;
SELECT isConstant(x), x FROM (SELECT 7 AS x UNION DISTINCT SELECT 7 UNION DISTINCT SELECT 7);
SELECT isConstant(x), x FROM (SELECT 1 AS x UNION ALL SELECT 1.0 UNION ALL SELECT 1);
-- The constants are compared after the conversion to the common type, as `UNION` compares them: `1` and `1.0` are the same, `0.` and `-0.` are not
SELECT isConstant(x), x FROM (SELECT 0. AS x UNION ALL SELECT -0. UNION ALL SELECT 0.) ORDER BY toString(x);
EXPLAIN QUERY TREE
SELECT 0 AS x, 1 AS y, 'a' AS z UNION ALL SELECT 0, 2, 'a' UNION ALL SELECT 0, 3, 'a';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 0 AS x, 1 AS y, 'a' AS z UNION ALL SELECT 0, 2, 'a' UNION ALL SELECT 0, 3, 'a';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 7 AS x UNION DISTINCT SELECT 7 UNION DISTINCT SELECT 7;

SELECT '-- The chain is still a UNION: its step rejects a ratio of its streams to the threads that does not suit, as it did';
SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_streams_for_union_step_to_max_threads_ratio = -1; -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_streams_for_union_step_to_max_threads_ratio = 1e30, max_threads = 4; -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SETTINGS max_streams_for_union_step_to_max_threads_ratio = 0.5, max_threads = 1;
SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_streams_for_union_step_to_max_threads_ratio = 1) SETTINGS max_streams_for_union_step_to_max_threads_ratio = -1; -- { serverError PARAMETER_OUT_OF_BOUND }
SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_streams_for_union_step_to_max_threads_ratio = -1);
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS max_streams_for_union_step_to_max_threads_ratio = 0.5, max_threads = 1;

SELECT '-- Not replaced: an element of WITH RECURSIVE is a recursive CTE, and a recursive CTE is a UNION';
WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT sum(a) FROM t;
WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3), u AS (SELECT a FROM t UNION ALL SELECT a + 10 FROM u WHERE a < 20) SELECT sum(a), count() FROM u;
SELECT countIf(explain LIKE '%TABLE_FUNCTION%'), countIf(explain LIKE '%UNION id%') FROM (EXPLAIN QUERY TREE WITH RECURSIVE t AS (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT sum(a) FROM t);
SELECT countIf(explain LIKE '%TABLE_FUNCTION%'), countIf(explain LIKE '%UNION id%') FROM (EXPLAIN QUERY TREE WITH t AS (SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT sum(a) FROM t);
WITH RECURSIVE s AS (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT number IN (SELECT n FROM s) FROM numbers(3) GROUP BY number IN (WITH s AS (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT n FROM s); -- { serverError NOT_AN_AGGREGATE }
WITH s AS (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT number IN (SELECT n FROM s) AS found FROM numbers(3) GROUP BY number IN (WITH s AS (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT n FROM s) ORDER BY found;

SELECT '-- A chain in PASTE JOIN requires an alias for a column of an ambiguous name, as a UNION does and a subquery does not';
SELECT number FROM (SELECT 1 AS number) PASTE JOIN (SELECT 5 AS number UNION ALL SELECT 6 UNION ALL SELECT 7); -- { serverError ALIAS_REQUIRED }
SELECT * FROM (SELECT 1 AS number) PASTE JOIN (SELECT 5 AS number UNION ALL SELECT 6 UNION ALL SELECT 7); -- { serverError ALIAS_REQUIRED }
SELECT count() FROM (SELECT 1 AS number) PASTE JOIN (SELECT 5 AS number UNION ALL SELECT 6 UNION ALL SELECT 7);
SELECT a, b FROM (SELECT 1 AS a) PASTE JOIN (SELECT 5 AS b UNION ALL SELECT 5 UNION ALL SELECT 5);
SELECT t.number, u.number FROM (SELECT 1 AS number) AS t PASTE JOIN (SELECT 5 AS number UNION ALL SELECT 5 UNION ALL SELECT 5) AS u;

SELECT '-- What is done for a subquery and not for a UNION is not done for a chain: uniq is not replaced by count, IN is not replaced by GLOBAL IN';
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT uniq(x) FROM (SELECT 1 AS x UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 3);
SELECT count() FROM remote('127.0.0.{1,2}', system.one) WHERE dummy IN (SELECT 0 UNION ALL SELECT 1 UNION ALL SELECT 2) SETTINGS prefer_global_in_and_join = 1, max_rows_to_transfer = 2;

SELECT '-- Not replaced: the query cache is in use, and it refuses a query that reads from the system database, which a query with no FROM does';
-- Without parallel replicas: their plan-based implementation does not use the query cache for subqueries at all,
-- so it does not look at what the subquery reads, with the replacement or without it.
SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) ORDER BY x SETTINGS use_query_cache = 1, query_cache_for_subqueries = 1, enable_parallel_replicas = 0; -- { serverError QUERY_CACHE_USED_WITH_SYSTEM_TABLE }
EXPLAIN SYNTAX oneline = 1, run_query_tree_passes = 1
SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3 SETTINGS use_query_cache = 1;
