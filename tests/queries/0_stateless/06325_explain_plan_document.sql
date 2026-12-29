-- `EXPLAIN plan_document = 1` writes the plan of a query as a plan document: the JSON text that `RUN PLAN` takes.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total Float64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 100, number FROM numbers(20000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

EXPLAIN plan_document = 1 SELECT c_id FROM t_doc_customers; -- { serverError SUPPORT_IS_DISABLED }

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the plan of a query for one node';
EXPLAIN plan_document = 1
SELECT c_region, sum(o_total) AS total
FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region ORDER BY total DESC LIMIT 3
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the document gives the rows of the query';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "top", "op": "sort", "input": "a", "by": ["total DESC"], "limit": 3}]}$plan$;

SELECT '-- steps and options that have no form in a document';
EXPLAIN plan_document = 1 SELECT c_region, count() FROM t_doc_customers GROUP BY c_region WITH TOTALS; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1, json = 1 SELECT c_id FROM t_doc_customers; -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a sort with a limit in two phases: each node returns its first rows, one node merges them';
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["o_total DESC"], "limit": 3, "phase": "final"}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["o_total DESC"], "limit": 3, "phase": "final"}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "input": "sh", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total"], "phase": "final"},
  {"id": "ps", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["total DESC"], "limit": 3, "phase": "final"}]}$plan$;

SELECT '-- sort phases that are not correct';
-- A partial sort without a final sort.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A final sort without a partial sort.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["o_total DESC"], "limit": 3, "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The two phases have different limits.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 2, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["o_total DESC"], "limit": 3, "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A sort in two phases must have a limit.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "ps", "kind": "gather"},
  {"id": "fs", "op": "sort", "input": "g", "by": ["o_total DESC"], "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Only a gather keeps the order of the rows.
RUN PLAN $plan${"version": 1, "result": "fs", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_total"], "mode": "parallel"},
  {"id": "ps", "op": "sort", "input": "o", "by": ["o_total DESC"], "limit": 3, "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "ps", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "fs", "op": "sort", "input": "sh", "by": ["o_total DESC"], "limit": 3, "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
