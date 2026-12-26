-- The right side of an `IN` in a plan document can be the rows of another plan of the document. The node with the
-- `IN` names the root node of that plan in its field `sets`, and its condition has the id of that node.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;
DROP TABLE IF EXISTS t_doc_regions;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
CREATE TABLE t_doc_regions (r_name String, r_active UInt8) ENGINE = MergeTree ORDER BY r_name;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
SYSTEM STOP MERGES t_doc_regions;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);
INSERT INTO t_doc_regions VALUES ('r0', 1), ('r1', 0), ('r2', 1), ('r3', 0), ('r4', 0);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- one node: the set of a read node, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'r1'"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"], "filter": "o_cust IN __plan_set_c", "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders
WHERE o_cust IN (SELECT c_id FROM t_doc_customers WHERE c_region = 'r1');

SELECT '-- the set of a filter node, whose plan uses another set';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_r", "op": "read", "table": "t_doc_regions", "columns": ["r_name"], "filter": "r_active = 1"},
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region IN __plan_set_r", "sets": ["__plan_set_r"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"]},
  {"id": "f", "op": "filter", "input": "o", "condition": "o_cust NOT IN __plan_set_c AND o_total < 10", "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "f", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders
WHERE o_cust NOT IN (SELECT c_id FROM t_doc_customers WHERE c_region IN (SELECT r_name FROM t_doc_regions WHERE r_active = 1))
    AND o_total < 10;

SELECT '-- a set with two columns, and two sets in one node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_pairs", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_id < 3"},
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'r1'"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"],
   "filter": "(o_cust, o_total) IN __plan_set_pairs OR (o_cust IN __plan_set_c AND o_id > 9990)", "sets": ["__plan_set_pairs", "__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_id) AS ids"]}]}$plan$;
SELECT count(), sum(o_id) FROM t_doc_orders
WHERE (o_cust, o_total) IN (SELECT o_cust, o_total FROM t_doc_orders WHERE o_id < 3)
    OR (o_cust IN (SELECT c_id FROM t_doc_customers WHERE c_region = 'r1') AND o_id > 9990);

SELECT '-- the document of a query with IN (subquery)';
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_orders WHERE o_cust IN (SELECT c_id FROM t_doc_customers WHERE c_region = 'r1')
SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT '-- the same with the condition in PREWHERE: the optimization of the plan fills the set';
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_orders WHERE o_cust IN (SELECT c_id FROM t_doc_customers WHERE c_region = 'r1')
SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the document of a document';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_set_r", "op": "read", "table": "t_doc_regions", "columns": ["r_name"], "filter": "r_active = 1"},
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region IN __plan_set_r", "sets": ["__plan_set_r"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"], "filter": "o_cust NOT IN __plan_set_c", "sets": ["__plan_set_c"]},
  {"id": "a", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a cluster: the plan of the set has its own exchanges';
RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "__plan_set_cg", "op": "exchange", "input": "c", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"], "filter": "o_cust IN __plan_set_cg", "sets": ["__plan_set_cg"],
   "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"}]}$plan$;

SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "__plan_set_cg", "op": "exchange", "input": "c", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"], "filter": "o_cust IN __plan_set_cg", "sets": ["__plan_set_cg"],
   "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"}]}$plan$;

SELECT '-- a cluster: a set whose plan uses another set, and a result node that is an exchange';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_r", "op": "read", "table": "t_doc_regions", "columns": ["r_name"], "filter": "r_active = 1"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region IN __plan_set_r", "sets": ["__plan_set_r"],
   "mode": "parallel"},
  {"id": "pd", "op": "distinct", "input": "c", "phase": "partial"},
  {"id": "cg", "op": "exchange", "input": "pd", "kind": "gather"},
  {"id": "__plan_set_fd", "op": "distinct", "input": "cg"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "o_cust NOT IN __plan_set_fd AND o_id < 2", "sets": ["__plan_set_fd"],
   "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"}]}$plan$;

SELECT '-- the document of a document for a cluster';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "__plan_set_cg", "op": "exchange", "input": "c", "kind": "gather"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "o_cust IN __plan_set_cg AND o_id < 7", "sets": ["__plan_set_cg"],
   "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"}]}$plan$;

SELECT '-- sets that are not correct';
-- The node names a set that its condition does not use.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "o_cust < 3", "sets": ["__plan_set_c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The right side of the `IN` is not a set of the node: the name is then a table.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"],
   "filter": "(o_cust, 'r1') IN t_doc_customers"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- A set that is not a node of the document.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "o_cust IN __plan_set_c", "sets": ["__plan_set_c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A node that is an input and a set.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "__plan_set_o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"]},
  {"id": "f", "op": "filter", "input": "__plan_set_o", "condition": "o_cust IN __plan_set_o", "sets": ["__plan_set_o"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Sets without a condition.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "sets": ["__plan_set_c"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The set has one column and the left side of the `IN` has two.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "(o_cust, o_total) IN __plan_set_c", "sets": ["__plan_set_c"]}]}$plan$; -- { serverError NUMBER_OF_COLUMNS_DOESNT_MATCH }
-- On a cluster the rows of a set go to one node. Here the plan of the set has no exchange that does it.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel"},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id"], "filter": "o_cust IN __plan_set_c", "sets": ["__plan_set_c"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
DROP TABLE t_doc_regions;
