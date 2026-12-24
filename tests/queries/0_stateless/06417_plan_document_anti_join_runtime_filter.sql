-- The runtime filter of an anti join drops the rows whose key is among the key values of the other input. A row with
-- `NULL` in the key has no match, so the filter must keep it.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_blocked;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_ref Nullable(UInt64)) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_blocked (b_cust UInt64, b_ref Nullable(UInt64)) ENGINE = MergeTree ORDER BY b_cust;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_blocked;
INSERT INTO t_doc_orders SELECT number, number % 100, if(number % 7 = 0, NULL, number % 100) FROM numbers(10000);
INSERT INTO t_doc_blocked SELECT number, if(number = 3, NULL, number) FROM numbers(90);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET enable_join_runtime_filters = 1, distributed_plan_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;

SELECT '-- one node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref", "o_cust"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_cust = b_cust;

SELECT '-- one node, a key that can be `NULL`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref;

SELECT '-- one node, `right anti`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["b", "o"], "kind": "right", "strictness": "anti", "on": "o_ref = b_ref"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref;

SELECT '-- a cluster';
SET log_comment = '06417_anti_join';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref", "o_cust"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["so", "sb"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SET log_comment = '';
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_cust = b_cust;

SELECT '-- a cluster, a key that can be `NULL`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["so", "sb"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref;

SELECT '-- a cluster, `right anti`';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["sb", "so"], "kind": "right", "strictness": "anti", "on": "o_ref = b_ref"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref;

SELECT '-- one more condition: a row with an equal key can be a row without a match';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref", "o_cust"], "mode": "parallel"},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["so", "sb"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust AND o_id > b_cust + 5000"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_cust = b_cust AND o_id > b_cust + 5000;

SELECT '-- the filter drops rows before they come to the join';
-- The tasks of the plan have their own rows in the log.
SYSTEM FLUSH LOGS query_log;
SELECT sum(ProfileEvents['RuntimeFilterRowsChecked']) > 0, sum(ProfileEvents['RuntimeFilterRowsPassed']) < sum(ProfileEvents['RuntimeFilterRowsChecked'])
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06417_anti_join';

DROP TABLE t_doc_orders;
DROP TABLE t_doc_blocked;
