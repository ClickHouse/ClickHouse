-- The sort of the rows for a window is a `sort` node of a plan document, as it is a step of the plan. So an expression
-- that the plan runs between that sort and the window step is a node between the two nodes, and it gets the rows in
-- the same order as in the plan. With `partition_by` the `sort` node gives each thread all rows of some partitions.

DROP TABLE IF EXISTS t_window_sort;

CREATE TABLE t_window_sort (v UInt64, f Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_window_sort VALUES (5, 0.), (4, -0.), (3, 1.), (2, 1.), (1, 2.);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the plan runs rowNumberInBlock above the sort for the window: the document has a project node there';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the rows of that document, then of the query';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"], "for_window": true},
  {"id": "p1", "op": "project", "input": "o", "columns": ["v", "rowNumberInBlock() AS n"]},
  {"id": "w", "op": "window", "input": "p1", "order_by": ["v ASC"], "functions": ["sum(n) AS s"], "fan_out": true},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_execute_functions_after_sorting = 1;

SELECT '-- the document of the same query when the plan runs the function below the sort';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 0,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- a partition key that is an expression is a column of a project node below the sort node, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["v", "v % 2 AS half"]},
  {"id": "o", "op": "sort", "input": "p", "by": ["half ASC", "v ASC"], "partition_by": ["half"], "for_window": true},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["row_number() AS first"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["count() AS second"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v ASC"]}]}$plan$;
SELECT v, v % 2 AS half, row_number() OVER (PARTITION BY half ORDER BY v), count() OVER (PARTITION BY half ORDER BY v)
FROM t_window_sort ORDER BY v;

SELECT '-- sort nodes for a window that are not correct';
-- The columns of `partition_by` are not the first columns of `by`.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC", "f ASC"], "partition_by": ["f"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v % 2 ASC", "v ASC"], "partition_by": ["v"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The values `-0.` and `0.` are equal, but they would go to different threads.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["f ASC", "v ASC"], "partition_by": ["f"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The sort of a window returns all rows.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"], "partition_by": ["v"], "limit": 2}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a partition key of the type Float64: one stream has all rows, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["f ASC", "v ASC"], "for_window": true},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["f"], "order_by": ["v ASC"], "functions": ["count() AS c"]},
  {"id": "s", "op": "sort", "input": "w", "by": ["v ASC"]}]}$plan$;
SELECT v, f, count() OVER (PARTITION BY f ORDER BY v) FROM t_window_sort ORDER BY v;

DROP TABLE t_window_sort;
