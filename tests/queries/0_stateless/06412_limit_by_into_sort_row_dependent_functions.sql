-- `LIMIT BY` applied to each sorted stream must not drop rows before a function that depends on the other rows.

SET max_threads = 4, max_block_size = 1000, query_plan_push_limit_by_into_sort = 1;
SET max_threads_min_free_memory_per_thread = 0;
SET allow_deprecated_error_prone_window_functions = 1;
SET explain_query_plan_default = 'legacy';
SET query_plan_execute_functions_after_sorting = 1;

-- 1
SELECT k, v, rowNumberInAllBlocks() AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k;
-- 2, 3, 4: the sort gets the per-stream LIMIT BY only when no such function is above it.
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v, rowNumberInAllBlocks() FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k) WHERE explain ILIKE '%Per-stream LIMIT BY columns%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v, runningDifference(v) FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k) WHERE explain ILIKE '%Per-stream LIMIT BY columns%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k) WHERE explain ILIKE '%Per-stream LIMIT BY columns%';
