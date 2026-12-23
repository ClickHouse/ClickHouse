-- A function that depends on the other rows, such as `rowNumberInAllBlocks`, is calculated before the sort, as written in the query.
-- The other expressions are still calculated after it.

SET max_threads = 1, max_block_size = 1000;
SET max_threads_min_free_memory_per_thread = 0;
SET allow_deprecated_error_prone_window_functions = 1;
SET explain_query_plan_default = 'legacy';
SET query_plan_execute_functions_after_sorting = 1, query_plan_push_limit_by_into_sort = 1;

-- https://github.com/ClickHouse/ClickHouse/issues/134385
SELECT number, r FROM (SELECT number, rowNumberInAllBlocks() AS r FROM numbers(3)) ORDER BY number DESC;
SELECT g, r, count() OVER (PARTITION BY g) AS c FROM (SELECT g, rowNumberInAllBlocks() AS r FROM (SELECT arrayJoin([2, 1, 2]) AS g)) ORDER BY r;
-- In a lambda.
SELECT number, a FROM (SELECT number, arrayMap(x -> runningDifference(x), range(number)) AS a FROM numbers(4)) ORDER BY number DESC;
-- In a branch of `if`, calculated only on the rows of that branch.
SELECT number, if(number % 2 = 0, runningDifference(number), 0) AS d FROM numbers(6) ORDER BY number DESC SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT number, if(number = 1, runningDifference(intDiv(1, number)), 0) AS d FROM numbers(2) ORDER BY number DESC;
-- Another `if` that uses the same lazily calculated argument.
SELECT number, if(number = 1, runningDifference(intDiv(1, number)), 0) AS d, if(number = 1, intDiv(1, number), 0) AS v
FROM numbers(2) ORDER BY number DESC SETTINGS short_circuit_function_evaluation = 'enable';
SELECT number, if(number = 1, runningDifference(intDiv(1, number)), 0) AS d, if(number = 1, intDiv(1, number) + 1, 0) AS v
FROM numbers(2) ORDER BY number DESC SETTINGS short_circuit_function_evaluation = 'force_enable';

-- https://github.com/ClickHouse/ClickHouse/issues/145735: the same result with any number of threads.
-- Blocks are numbered in the order they come, so only the number of the row in its block is shown.
SELECT k, v, rowNumberInAllBlocks() % 1000 AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k;
SELECT k, v, rowNumberInAllBlocks() % 1000 AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k SETTINGS max_threads = 4;
-- The sort still applies the `LIMIT BY` to each sorted stream.
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v, rowNumberInAllBlocks() AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k SETTINGS max_threads = 4) WHERE explain ILIKE '%Per-stream LIMIT BY columns%';

-- A top-N query: `toString` is still calculated after the sort, `rowNumberInAllBlocks` before it.
SELECT number, rowNumberInAllBlocks() AS r, toString(number) AS s FROM numbers(10) ORDER BY number DESC LIMIT 3;
SELECT arrayStringConcat(arrayFilter(x -> x != '', groupArray(multiIf(
    explain ILIKE '%Sorting (%', 'Sorting',
    explain ILIKE '%FUNCTION toString%', 'toString',
    explain ILIKE '%FUNCTION rowNumberInAllBlocks%', 'rowNumberInAllBlocks', ''))), ' ')
FROM (EXPLAIN actions = 1 SELECT number, rowNumberInAllBlocks() AS r, toString(number) AS s FROM numbers(10) ORDER BY number DESC LIMIT 3);

-- A top-N query over a skip index: the granules the index would skip are rows that `rowNumberInAllBlocks` must see.
DROP TABLE IF EXISTS t_row_dependent_top_k;
CREATE TABLE t_row_dependent_top_k (x UInt64, INDEX ix x TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8, index_granularity_bytes = 10485760;
INSERT INTO t_row_dependent_top_k SELECT number FROM numbers(100);
SELECT x, rowNumberInAllBlocks() FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT x, rowNumberInAllBlocks() FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000) WHERE explain ILIKE '%Filter TopK Granules%';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT x, toString(x) FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000) WHERE explain ILIKE '%Filter TopK Granules%';
DROP TABLE t_row_dependent_top_k;
