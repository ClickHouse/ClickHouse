-- A plan document is a query plan that a client writes as JSON. `RUN PLAN` checks the document and runs it as it
-- is written: the server does not change the order or the place of the operators and of the exchanges.

DROP TABLE IF EXISTS t_plan_orders;
DROP TABLE IF EXISTS t_plan_customers;

CREATE TABLE t_plan_orders (o_id UInt64, o_cust UInt64, o_total Float64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_plan_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_plan_orders;
SYSTEM STOP MERGES t_plan_customers;
INSERT INTO t_plan_orders SELECT number, number % 100, number FROM numbers(20000);
INSERT INTO t_plan_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"]}]}'; -- { serverError SUPPORT_IS_DISABLED }

SET allow_experimental_query_plan_document = 1;

SELECT '-- a plan for one node';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "inner", "on": "o_cust = c_id"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"]},
  {"id": "f", "op": "filter", "input": "a", "condition": "c_region != 'r0'"},
  {"id": "p", "op": "project", "input": "f", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["thousands DESC"]},
  {"id": "top", "op": "limit", "input": "s", "limit": 3}]}$plan$;

SELECT '-- the same in SQL';
SELECT c_region, sum(o_total) / 1000 AS thousands, count() AS orders_count
FROM t_plan_orders JOIN t_plan_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region HAVING c_region != 'r0' ORDER BY thousands DESC LIMIT 3;

SELECT '-- documents that are not correct';
RUN PLAN 'SELECT 1'; -- { serverError BAD_ARGUMENTS }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "hint": 1}]}'; -- { serverError BAD_ARGUMENTS }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["nope"]}]}'; -- { serverError UNKNOWN_IDENTIFIER }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "filter": "c_id IN (SELECT o_cust FROM t_plan_orders)"}]}'; -- { serverError NOT_IMPLEMENTED }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers UNION ALL SELECT 1", "columns": ["c_id"]}]}'; -- { serverError SYNTAX_ERROR }
RUN PLAN '{"version": 1, "result": "c", "nodes": [{"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id"], "mode": "parallel"}]}'; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- shuffle join, aggregation in two phases';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "final"},
  {"id": "top", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "final"},
  {"id": "top", "op": "sort", "input": "fa", "by": ["total DESC"], "limit": 3}]}$plan$;

SELECT '-- broadcast join, partial aggregation, shuffle of the states, a projection after the gather';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "input": "sh", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "final"},
  {"id": "g", "op": "exchange", "input": "fa", "kind": "gather"},
  {"id": "p", "op": "project", "input": "g", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "top", "op": "sort", "input": "p", "by": ["thousands DESC"], "limit": 3}]}$plan$;

-- The gather stays below the steps of the `project` node: the projection runs after the gather, as in the document.
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 10", "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id"},
  {"id": "pa", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "partial"},
  {"id": "sh", "op": "exchange", "input": "pa", "kind": "shuffle", "keys": ["c_region"]},
  {"id": "fa", "op": "aggregate", "input": "sh", "keys": ["c_region"], "aggregates": ["sum(o_total) AS total", "count() AS orders_count"], "phase": "final"},
  {"id": "g", "op": "exchange", "input": "fa", "kind": "gather"},
  {"id": "p", "op": "project", "input": "g", "columns": ["c_region", "total / 1000 AS thousands", "orders_count"]},
  {"id": "top", "op": "sort", "input": "p", "by": ["thousands DESC"], "limit": 3}]}$plan$;

SELECT '-- the same in SQL on one node';
SELECT c_region, sum(o_total) AS total, count() AS orders_count
FROM t_plan_orders JOIN t_plan_customers ON o_cust = c_id
WHERE o_total > 10 GROUP BY c_region ORDER BY total DESC LIMIT 3;

SELECT '-- distributed plans that are not correct';
-- The result is on all nodes: no gather.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_id", "o_cust"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_id"]},
  {"id": "f", "op": "filter", "input": "sh", "condition": "o_cust = 1"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A join of a table that every node reads in parts with a table that one node reads.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A shuffle by a column that is not the join key.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "c", "op": "read", "table": "t_plan_customers", "columns": ["c_id", "c_region"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_total"]},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- An aggregation in one phase on all nodes, with an input that is not shuffled by the keys.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_plan_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "a", "op": "aggregate", "input": "o", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_plan_orders;
DROP TABLE t_plan_customers;
