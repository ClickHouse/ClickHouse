-- `EXPLAIN` with `fragments = 1` or `tree = 1` shows the fragments of a plan document with exchanges, as it does for a
-- distributed plan of a query.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_cust;
CREATE TABLE t_doc_customers (c_id UInt64) ENGINE = MergeTree ORDER BY c_id;
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number % 100, number FROM numbers(1000);
INSERT INTO t_doc_customers SELECT number FROM numbers(50);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
-- The number of tasks and the kind of the exchanges are in the output.
SET param__internal_cascades_cluster_node_count = 3;
SET distributed_plan_force_exchange_kind = 'Streaming';
SET enable_join_runtime_filters = 0;
-- Otherwise the filter can be a part of the read.
SET optimize_move_to_prewhere = 0;
-- In ClickHouse Cloud a scan on shared storage is replaced by `ReadFromMergeTreeAtWorker`.
SET distributed_plan_prefer_replicas_over_workers = 1;

SELECT '-- fragments of a join with two shuffles';
EXPLAIN fragments = 1, actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "mode": "parallel"},
  {"id": "x_orders", "op": "exchange", "kind": "shuffle", "input": "o", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "mode": "parallel"},
  {"id": "x_customers", "op": "exchange", "kind": "shuffle", "input": "c", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["x_orders", "x_customers"], "on": "o_cust = c_id"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$;

SELECT '-- tree';
EXPLAIN tree = 1, estimates = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "x", "op": "exchange", "kind": "scatter", "input": "o", "keys": ["dummy"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "x"}]}$plan$;

SELECT '-- JSON';
EXPLAIN fragments = 1, json = 1, actions = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "x", "op": "exchange", "kind": "scatter", "input": "o", "keys": ["dummy"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "x"}]}$plan$
FORMAT TSVRaw;

-- The server that starts the query makes the set, so its plan is not a fragment.
SELECT '-- a filter with a set';
EXPLAIN fragments = 1, actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "__plan_set_c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"], "mode": "parallel", "filter": "o_cust IN __plan_set_c", "sets": ["__plan_set_c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "o"}]}$plan$;

SELECT '-- a document without exchanges is one fragment';
EXPLAIN fragments = 1, actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_total"]}]}$plan$;

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
