-- The document of a plan gives the rows of that plan. Two shapes of a filter need care in the export:
-- a filter that also returns a column whose values depend on the rows it is computed on, and a filter on one use
-- of a node that has more than one use.

DROP TABLE IF EXISTS t_doc_export_rows;
CREATE TABLE t_doc_export_rows (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_doc_export_rows SELECT number FROM numbers(10);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a filter that returns a column of a function that depends on the rows has no document';
-- The plan computes `r` one time, on all rows, for the condition and for the result. A document computes the
-- columns of a filter above it, on the rows that pass, where these functions give other values.
EXPLAIN plan_document = 1
SELECT n, rowNumberInBlock() AS r FROM t_doc_export_rows WHERE r % 2 = 0 ORDER BY n; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT n, rand() AS r FROM t_doc_export_rows WHERE r % 2 = 0 ORDER BY n; -- { serverError NOT_IMPLEMENTED }

SELECT '-- such a function only in the condition has a document';
EXPLAIN plan_document = 1
SELECT n FROM t_doc_export_rows WHERE rowNumberInBlock() % 2 = 0
SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the node `r` has two uses and only one of them has a filter';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "n < 5"},
  {"id": "l", "op": "project", "input": "f", "columns": ["n AS ln"]},
  {"id": "rr", "op": "project", "input": "r", "columns": ["n AS rn"]},
  {"id": "j", "op": "join", "inputs": ["l", "rr"], "kind": "inner", "on": "ln % 1 = rn % 1"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the document of that plan keeps the filter out of the node with two uses';
-- The planner gives the join a constant column for `count` only with this setting, and the document shows it.
SET query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "n < 5"},
  {"id": "l", "op": "project", "input": "f", "columns": ["n AS ln"]},
  {"id": "rr", "op": "project", "input": "r", "columns": ["n AS rn"]},
  {"id": "j", "op": "join", "inputs": ["l", "rr"], "kind": "inner", "on": "ln % 1 = rn % 1"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- that document gives the rows of the plan';
RUN PLAN $plan${"version": 1, "result": "project_8", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_export_rows", "columns": ["n"]},
  {"id": "filter_2", "op": "filter", "input": "read_1", "condition": "n < 5"},
  {"id": "project_3", "op": "project", "input": "filter_2", "columns": ["n AS ln"]},
  {"id": "project_4", "op": "project", "input": "read_1", "columns": ["n AS rn"]},
  {"id": "join_5", "op": "join", "inputs": ["project_3", "project_4"], "kind": "inner", "on": "(ln % 1) = (rn % 1)"},
  {"id": "project_6", "op": "project", "input": "join_5", "columns": ["0 AS __join_result_dummy"]},
  {"id": "aggregate_7", "op": "aggregate", "input": "project_6", "keys": [], "aggregates": ["count() AS count_1"]},
  {"id": "project_8", "op": "project", "input": "aggregate_7", "columns": ["count_1 AS c"]}]}$plan$;

DROP TABLE t_doc_export_rows;
