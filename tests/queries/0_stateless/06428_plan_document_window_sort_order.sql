-- A `window` node of a plan document sorts its input: the document has no node for the sort of the rows for a window.
-- An expression whose values change with the order of the rows cannot move over that sort. The server refuses the
-- two cases where it would: the export of a plan that runs a function with a state between the sort and the window
-- step, and `"sorted_input": true` on a node that sorts by an expression.

DROP TABLE IF EXISTS t_window_sort;

CREATE TABLE t_window_sort (v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_window_sort VALUES (5), (4), (3), (2), (1);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the plan runs rowNumberInBlock above the sort for the window: in a document it would run below the sort';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the document of the same query when the plan runs the function below the sort';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 0;

SELECT '-- sorted_input on a node that sorts by an expression: the expression has other values above the lower node';
RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "w1", "op": "window", "input": "r", "order_by": ["rowNumberInBlock() DESC"], "functions": ["row_number() AS first"]},
  {"id": "w2", "op": "window", "input": "w1", "order_by": ["rowNumberInBlock() DESC"], "functions": ["row_number() AS second"],
   "sorted_input": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- sorted_input on a node whose partition key is an expression';
RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v % 2"], "order_by": ["v ASC"],
   "functions": ["row_number() AS first"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v % 2"], "order_by": ["v ASC"],
   "functions": ["count() AS second"], "sorted_input": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a project node makes a column of the expression: the upper node takes the order, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["v", "v % 2 AS half"]},
  {"id": "w1", "op": "window", "input": "p", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["row_number() AS first"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["count() AS second"], "sorted_input": true},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v ASC"]}]}$plan$;
SELECT v, v % 2 AS half, row_number() OVER (PARTITION BY half ORDER BY v), count() OVER (PARTITION BY half ORDER BY v)
FROM t_window_sort ORDER BY v;

DROP TABLE t_window_sort;
