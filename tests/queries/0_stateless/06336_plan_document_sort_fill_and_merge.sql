-- A `fill` node of a plan document is the `WITH FILL` of `ORDER BY`: it adds rows between the rows of a `sort` node
-- below. On a cluster, a `sort` node without a limit sorts the rows of each node, and a gather `exchange` with
-- `sorted_by` merges them in this order.

DROP TABLE IF EXISTS t_doc_points;

CREATE TABLE t_doc_points (p_id UInt64, p_x UInt32, p_value UInt64) ENGINE = MergeTree ORDER BY p_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_points;
INSERT INTO t_doc_points SELECT number, number * 3, number * 10 FROM numbers(4);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a fill node above a sort node, then the same query';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC", "p_value DESC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC WITH FILL FROM 0 TO 12 STEP 2", "p_value DESC"]}]}$plan$;
SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL FROM 0 TO 12 STEP 2, p_value DESC;

SELECT '-- the document of a query with `WITH FILL`';
EXPLAIN plan_document = 1 SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL FROM 0 TO 12 STEP 2
SETTINGS optimize_read_in_order = 0, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- fill nodes that are not correct';
-- The rows of the input do not come in the order of the node.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "f", "op": "fill", "input": "r", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_value ASC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No element adds rows.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Only a fill node adds rows.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `INTERPOLATE` has no form in a document';
EXPLAIN plan_document = 1
SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL STEP 2 INTERPOLATE (p_value AS p_value + 1); -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

INSERT INTO t_doc_points SELECT number, number % 50, number FROM numbers(10, 2000);

SELECT '-- each node sorts its rows, a gather merges them, then the same query';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]},
  {"id": "top", "op": "limit", "input": "g", "limit": 5}]}$plan$;
SELECT p_x, p_value FROM t_doc_points WHERE p_value % 300 = 7 ORDER BY p_x DESC, p_value ASC LIMIT 5;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]}]}$plan$;

SELECT '-- gathers with an order that are not correct';
-- The rows below the gather do not have the order.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather", "sorted_by": ["p_x DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Only a gather merges sorted rows.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC"]},
  {"id": "sh", "op": "exchange", "input": "s", "kind": "shuffle", "keys": ["p_x"], "sorted_by": ["p_x DESC"]},
  {"id": "g", "op": "exchange", "input": "sh", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_points;
