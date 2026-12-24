-- The `union`, `intersect` and `except` nodes of a plan document take the columns of their inputs by position. The
-- columns of the result have the names of the first input.

DROP TABLE IF EXISTS t_doc_left;
DROP TABLE IF EXISTS t_doc_right;

CREATE TABLE t_doc_left (l_id UInt64, l_kind UInt8) ENGINE = MergeTree ORDER BY l_id;
CREATE TABLE t_doc_right (r_id UInt64, r_kind UInt16) ENGINE = MergeTree ORDER BY r_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_left;
SYSTEM STOP MERGES t_doc_right;
-- The kinds of the left table: 0, 1, 2, each 4 times. The kinds of the right table: 1 one time, 2 two times, 3 three times.
INSERT INTO t_doc_left SELECT number, number % 3 FROM numbers(12);
INSERT INTO t_doc_right VALUES (1, 1), (2, 2), (3, 2), (4, 3), (5, 3), (6, 3);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- union: all rows of three inputs, the column types become one type';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "r2", "op": "read", "table": "t_doc_right", "columns": ["r_id"], "filter": "r_id > 4"},
  {"id": "u", "op": "union", "inputs": ["l", "r", "r2"]},
  {"id": "a", "op": "aggregate", "input": "u", "aggregates": ["count() AS rows_of_union", "sum(l_kind) AS total", "toTypeName(any(l_kind)) AS type"]}]}$plan$;

SELECT '-- intersect: a row is in the result as many times as both inputs have it';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "i", "op": "intersect", "inputs": ["l", "r"]},
  {"id": "s", "op": "sort", "input": "i", "by": ["l_kind ASC"]}]}$plan$;

SELECT '-- intersect with distinct';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "i", "op": "intersect", "inputs": ["l", "r"], "distinct": true},
  {"id": "s", "op": "sort", "input": "i", "by": ["l_kind ASC"]}]}$plan$;

SELECT '-- except: the rows of the first input that are left after one row is taken for each equal row of the second';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "e", "op": "except", "inputs": ["l", "r"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["l_kind ASC"]}]}$plan$;

SELECT '-- except with distinct';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "e", "op": "except", "inputs": ["l", "r"], "distinct": true},
  {"id": "s", "op": "sort", "input": "e", "by": ["l_kind ASC"]}]}$plan$;

SELECT '-- the document of a plan from a document has the same nodes';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "e", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "r2", "op": "read", "table": "t_doc_right", "columns": ["r_id"]},
  {"id": "r3", "op": "read", "table": "t_doc_right", "columns": ["r_kind"], "filter": "r_id > 4"},
  {"id": "u", "op": "union", "inputs": ["l", "r"]},
  {"id": "i", "op": "intersect", "inputs": ["u", "r2"], "distinct": true},
  {"id": "e", "op": "except", "inputs": ["i", "r3"]}]}$plan$;

SELECT '-- the documents of queries: `INTERSECT DISTINCT` is a join in the plan of a query, `EXCEPT ALL` is its own step';
EXPLAIN plan_document = 1
SELECT l_kind FROM t_doc_left INTERSECT DISTINCT SELECT r_kind FROM t_doc_right
SETTINGS rewrite_intersect_except_distinct_to_join = 1, enable_join_runtime_filters = 0, query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1
SELECT l_kind FROM t_doc_left EXCEPT ALL SELECT r_kind FROM t_doc_right
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- nodes that are not correct';
-- The inputs have different numbers of columns.
RUN PLAN $plan${"version": 1, "result": "u", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_id", "l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "u", "op": "union", "inputs": ["l", "r"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A union of one input.
RUN PLAN $plan${"version": 1, "result": "u", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "u", "op": "union", "inputs": ["l"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- An intersect of three inputs.
RUN PLAN $plan${"version": 1, "result": "i", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "r2", "op": "read", "table": "t_doc_right", "columns": ["r_id"]},
  {"id": "i", "op": "intersect", "inputs": ["l", "r", "r2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A node that is an input of two nodes, and no join has these two nodes below it.
RUN PLAN $plan${"version": 1, "result": "e", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"]},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"]},
  {"id": "u", "op": "union", "inputs": ["l", "r"]},
  {"id": "e", "op": "except", "inputs": ["u", "r"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- a union of the rows that all nodes of the cluster read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"], "mode": "parallel"},
  {"id": "u", "op": "union", "inputs": ["l", "r"]},
  {"id": "g", "op": "exchange", "input": "u", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS rows_of_union", "sum(l_kind) AS total"]}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"], "mode": "parallel"},
  {"id": "u", "op": "union", "inputs": ["l", "r"]},
  {"id": "g", "op": "exchange", "input": "u", "kind": "gather"}]}$plan$;

SELECT '-- an except on one node, after a gather of each input';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_left", "columns": ["l_kind"], "mode": "parallel"},
  {"id": "gl", "op": "exchange", "input": "l", "kind": "gather"},
  {"id": "r", "op": "read", "table": "t_doc_right", "columns": ["r_kind"], "mode": "parallel"},
  {"id": "gr", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "e", "op": "except", "inputs": ["gl", "gr"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["l_kind ASC"]}]}$plan$;

DROP TABLE t_doc_left;
DROP TABLE t_doc_right;
