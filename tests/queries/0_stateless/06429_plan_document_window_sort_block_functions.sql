-- `blockSize` and `blockSerializedSize` have no state, but their values change with the blocks, and a sort makes other
-- blocks. A plan document has a node for each step of the plan, so such a function runs in the same place as in the
-- plan of the query: above the sort for a window, or between the sort and the step of `WITH FILL`.

DROP TABLE IF EXISTS t_window_blocks;

-- Each row is in a partition of its own, so the table gives blocks of one row and no merge changes that.
CREATE TABLE t_window_blocks (v UInt64) ENGINE = MergeTree PARTITION BY v ORDER BY tuple();
INSERT INTO t_window_blocks SELECT number FROM numbers(6);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The values of `blockSize` are the sizes of the blocks, so the test needs the same blocks in each run.
SET max_threads = 1, max_block_size = 65409, optimize_read_in_order = 0, query_plan_reuse_storage_ordering_for_window_functions = 0;

SELECT '-- the plan runs blockSize above the sort for the window: the document has a project node there';
EXPLAIN plan_document = 1
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the rows of that document, then of the query: the sort returns one block of 6 rows';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"], "for_window": true},
  {"id": "p1", "op": "project", "input": "o", "columns": ["v", "blockSize() AS b"]},
  {"id": "w", "op": "window", "input": "p1", "order_by": ["v ASC"], "functions": ["sum(b) AS s"], "fan_out": true},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_execute_functions_after_sorting = 1;

SELECT '-- the same with blockSize below the sort: the function gets the blocks of one row of the table, then the query';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "p1", "op": "project", "input": "r", "columns": ["v", "blockSize() AS b"]},
  {"id": "o", "op": "sort", "input": "p1", "by": ["v ASC"], "for_window": true},
  {"id": "w", "op": "window", "input": "o", "order_by": ["v ASC"], "functions": ["sum(b) AS s"], "fan_out": true},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_execute_functions_after_sorting = 0;

SELECT '-- the plan runs blockSerializedSize above the sort for the window';
EXPLAIN plan_document = 1
SELECT v, sum(blockSerializedSize(v)) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the plan runs blockSize between the sort and the step of WITH FILL';
EXPLAIN plan_document = 1
SELECT v, blockSize() AS b FROM t_window_blocks ORDER BY v DESC WITH FILL
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1, max_block_size = 4;

SELECT '-- the rows of that document, then of the query: the sort returns blocks of 4 rows';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v DESC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v", "blockSize() AS b"]},
  {"id": "f", "op": "fill", "input": "p", "by": ["v DESC WITH FILL"]}]}$plan$ SETTINGS max_block_size = 4;
SELECT v, blockSize() AS b FROM t_window_blocks ORDER BY v DESC WITH FILL
SETTINGS query_plan_execute_functions_after_sorting = 1, max_block_size = 4;

SELECT '-- a runtime filter below blockSize would make smaller blocks, so the document cannot have it there';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_window_blocks", "columns": ["v"], "apply_runtime_filters": [{"id": "rf", "key": "v"}]},
  {"id": "po", "op": "project", "input": "o", "columns": ["v", "blockSize() AS b"]},
  {"id": "c", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "pc", "op": "project", "input": "c", "columns": ["v AS k"]},
  {"id": "j", "op": "join", "inputs": ["po", "pc"], "on": "v = k",
   "build_runtime_filters": [{"id": "rf", "key": "k"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_window_blocks;
