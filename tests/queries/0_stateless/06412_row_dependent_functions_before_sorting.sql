-- A function that depends on the other rows, such as `rowNumberInAllBlocks`, is calculated before the sort, as written in the query.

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
-- A stateful function that gives the same value for the same arguments is still calculated after the sort:
-- `timeSeriesIdToTags` reads the tags that `timeSeriesStoreTags` in `ORDER BY` stored.
SELECT id, timeSeriesIdToTags(id) FROM values('id UInt64, tags Array(Tuple(String, String))', (1, [('k', 'v')])) ORDER BY id, tags, timeSeriesStoreTags(id, tags);

-- https://github.com/ClickHouse/ClickHouse/issues/145735: the same result with any number of threads.
-- Blocks are numbered in the order they come, so only the number of the row in its block is shown.
SELECT k, v, rowNumberInAllBlocks() % 1000 AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k;
SELECT k, v, rowNumberInAllBlocks() % 1000 AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k SETTINGS max_threads = 4;
-- The sort still applies the `LIMIT BY` to each sorted stream.
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, v, rowNumberInAllBlocks() AS rn FROM (SELECT number % 5 AS k, number AS v FROM numbers_mt(20000)) ORDER BY k, v LIMIT 1 BY k SETTINGS max_threads = 4) WHERE explain ILIKE '%Per-stream LIMIT BY columns%';

-- A top-N query.
SELECT number, rowNumberInAllBlocks() AS r FROM numbers(10) ORDER BY number DESC LIMIT 3;

-- A top-N query over a skip index: the granules the index would skip are rows that `rowNumberInAllBlocks` must see.
-- With parallel replicas, `rowNumberInAllBlocks` in the read numbers the rows of each replica separately.
SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS t_row_dependent_top_k;
CREATE TABLE t_row_dependent_top_k (x UInt64, INDEX ix x TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8, index_granularity_bytes = 10485760;
INSERT INTO t_row_dependent_top_k SELECT number FROM numbers(100);
SELECT x, rowNumberInAllBlocks() FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000;
SELECT count() FROM (EXPLAIN indexes = 1 SELECT x, rowNumberInAllBlocks() FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000) WHERE explain ILIKE '%Filter TopK Granules%';
SELECT count() FROM (EXPLAIN indexes = 1 SELECT x, toString(x) FROM t_row_dependent_top_k ORDER BY x DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, query_plan_max_limit_for_top_k_optimization = 1000) WHERE explain ILIKE '%Filter TopK Granules%';
DROP TABLE t_row_dependent_top_k;

-- The same for `rowNumberInAllBlocks` in the PREWHERE or the row policy of the read: the index would skip granules while reading.
-- The index is used while reading only without a throwing `max_rows_to_read`, which the CI profile sets.
SET max_block_size = 3, use_skip_indexes_for_top_k = 1, use_skip_indexes_on_data_read = 1, query_plan_max_limit_for_top_k_optimization = 1000, max_rows_to_read = 0;
SET use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0, query_plan_optimize_lazy_materialization = 0, force_primary_key_reverse_order = 0;
DROP TABLE IF EXISTS t_row_dependent_top_k_filter;
CREATE TABLE t_row_dependent_top_k_filter (i UInt64, x UInt64, INDEX ix x TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY i SETTINGS index_granularity = 3, index_granularity_bytes = 10485760;
INSERT INTO t_row_dependent_top_k_filter SELECT number, if(number % 6 < 3, 1000000 + number, number) FROM numbers(60);
SELECT i FROM t_row_dependent_top_k_filter PREWHERE rowNumberInAllBlocks() % 5 = 0 ORDER BY x DESC LIMIT 3;
CREATE ROW POLICY p_06412_top_k ON t_row_dependent_top_k_filter USING rowNumberInAllBlocks() % 5 = 0 TO ALL;
SELECT i FROM t_row_dependent_top_k_filter ORDER BY x DESC LIMIT 3;
SELECT i FROM t_row_dependent_top_k_filter ORDER BY x DESC LIMIT 3 SETTINGS use_top_k_dynamic_filtering = 0;
DROP ROW POLICY p_06412_top_k ON t_row_dependent_top_k_filter;
-- Another PREWHERE still lets the index skip them.
SELECT i FROM t_row_dependent_top_k_filter PREWHERE i % 5 = 0 ORDER BY x DESC LIMIT 3 SETTINGS log_comment = '06412_top_k_prewhere' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT read_rows < 60 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06412_top_k_prewhere' AND type = 'QueryFinish' AND event_date >= yesterday()
SETTINGS max_block_size = 65536;

-- An expression that stays below the sort because of `rowNumberInAllBlocks` can read a column after the `LIMIT` (lazy materialization).
-- `intDiv` is still calculated only for the rows where the condition of `if` is true.
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SELECT x, rowNumberInAllBlocks() AS r, if(x != 3, intDiv(100, x - 3), i) AS v FROM t_row_dependent_top_k_filter ORDER BY x LIMIT 3;
SELECT x, rowNumberInAllBlocks() AS r, if(x != 3, intDiv(100, x - 3), i) AS v FROM t_row_dependent_top_k_filter ORDER BY x LIMIT 3 SETTINGS short_circuit_function_evaluation = 'force_enable';
-- Another column is still read after the `LIMIT`.
SELECT count() > 0 FROM (EXPLAIN SELECT x, rowNumberInAllBlocks() AS r, if(x != 3, intDiv(100, x - 3), 0) AS v, i FROM t_row_dependent_top_k_filter ORDER BY x LIMIT 3) WHERE explain ILIKE '%LazilyRead%';
DROP TABLE t_row_dependent_top_k_filter;
