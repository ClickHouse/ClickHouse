-- A plan document can have an aggregation in one phase above a shuffle of the input rows. The optimizer does not
-- choose such a plan when it does not know the number of the groups, but a document with it is a correct plan.

DROP TABLE IF EXISTS t_doc_orders;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

-- Each equality of a column with itself divides the row estimate by the number of the column's values, so the
-- estimate is less than one row and the number of the groups is not known.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"],
   "filter": "o_cust = o_cust AND o_total = o_total", "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "a", "op": "aggregate", "input": "sh", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "f", "op": "filter", "input": "a", "condition": "o_cust < 3"},
  {"id": "g", "op": "exchange", "input": "f", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["o_cust ASC"]}]}$plan$;
SELECT o_cust, sum(o_total) FROM t_doc_orders WHERE o_cust < 3 GROUP BY o_cust ORDER BY o_cust;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"],
   "filter": "o_cust = o_cust AND o_total = o_total", "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "a", "op": "aggregate", "input": "sh", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"}]}$plan$;

DROP TABLE t_doc_orders;
