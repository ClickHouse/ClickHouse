-- A `limit` node of a plan document with only an `offset` is `OFFSET m` without `LIMIT`: it drops the first rows of
-- its input and returns all the others.

DROP TABLE IF EXISTS t_doc_steps;

CREATE TABLE t_doc_steps (s_id UInt64, s_value UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_steps;
INSERT INTO t_doc_steps SELECT number, (number * 3) % 10 FROM numbers(10);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- all rows of the sort but the first 7, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "s", "offset": 7}]}$plan$;
SELECT s_id, s_value FROM t_doc_steps ORDER BY s_value DESC OFFSET 7;

SELECT '-- an offset that is more than the number of rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 100}]}$plan$;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the plan has an `Offset` step and no `Limit` step';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "s", "offset": 7}]}$plan$;

SELECT '-- the document of a query with `OFFSET` and no `LIMIT`';
EXPLAIN plan_document = 1 SELECT s_id FROM t_doc_steps ORDER BY s_value DESC OFFSET 7
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0;

SELECT '-- the node needs a limit or an offset';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 0}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- each node of a cluster sorts its rows, a gather merges them, one node drops the first rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "g", "offset": 7}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "g", "offset": 7}]}$plan$;

DROP TABLE t_doc_steps;
