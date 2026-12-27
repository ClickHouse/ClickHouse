-- A `project` node of a plan document can have an `IN` with the rows of another plan of the document in its columns.
-- The server makes such a plan for a query with an `IN` in the select list, in an argument of an aggregate function,
-- or in a key of `GROUP BY` or of `ORDER BY`.

DROP TABLE IF EXISTS t_in_orders;
DROP TABLE IF EXISTS t_in_customers;

CREATE TABLE t_in_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_in_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_in_orders;
SYSTEM STOP MERGES t_in_customers;
INSERT INTO t_in_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_in_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- an IN in a column of a project node, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_in_customers", "columns": ["c_id"], "filter": "c_region = 'r1'"},
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust", "o_total"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_total", "o_cust IN __plan_set_c AS is_r1"], "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "p", "keys": ["is_r1"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["is_r1 ASC"]}]}$plan$;
SELECT o_cust IN (SELECT c_id FROM t_in_customers WHERE c_region = 'r1') AS is_r1, count(), sum(o_total)
FROM t_in_orders GROUP BY is_r1 ORDER BY is_r1;

SELECT '-- a read node and a project node name one set, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_in_customers", "columns": ["c_id"], "filter": "c_region = 'r1'"},
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust"], "filter": "o_cust IN __plan_set_c OR o_id < 10", "sets": ["__plan_set_c"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_cust NOT IN __plan_set_c AS is_other"], "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "p", "aggregates": ["count() AS orders", "sum(is_other) AS others"]}]}$plan$;
SELECT count(), sum(is_other) FROM
(
    SELECT o_cust NOT IN (SELECT c_id FROM t_in_customers WHERE c_region = 'r1') AS is_other FROM t_in_orders
    WHERE o_cust IN (SELECT c_id FROM t_in_customers WHERE c_region = 'r1') OR o_id < 10
);

SELECT '-- the document of a query with IN (subquery) in an argument of an aggregate function';
EXPLAIN plan_document = 1
SELECT countIf(o_cust IN (SELECT c_id FROM t_in_customers WHERE c_region = 'r1')) FROM t_in_orders
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the document of a document';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_in_customers", "columns": ["c_id"], "filter": "c_region = 'r1'"},
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust", "o_total"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_total", "o_cust IN __plan_set_c AS is_r1"], "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "p", "keys": ["is_r1"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["is_r1 ASC"]}]}$plan$;

SELECT '-- sets of a project node that are not correct';
-- No column of the node has `IN c`.
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_in_customers", "columns": ["c_id"]},
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_cust + 1 AS next_cust"], "sets": ["__plan_set_c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The node does not name the set of its `IN`.
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_cust IN c AS is_customer"]}]}$plan$; -- { serverError UNKNOWN_IDENTIFIER }
-- The right side of the `IN` reads a table.
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_cust IN (SELECT c_id FROM t_in_customers) AS is_customer"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

SELECT '-- a cluster: the rows of the set go to one node, and the project node is on each node that reads';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "c", "op": "read", "table": "t_in_customers", "columns": ["c_id"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "__plan_set_cg", "op": "exchange", "input": "c", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_in_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_total", "o_cust IN __plan_set_cg AS is_r1"], "sets": ["__plan_set_cg"]},
  {"id": "pa", "op": "aggregate", "input": "p", "keys": ["is_r1"], "aggregates": ["count() AS orders", "sum(o_total) AS total"],
   "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["is_r1 ASC"]}]}$plan$;

DROP TABLE t_in_orders;
DROP TABLE t_in_customers;
