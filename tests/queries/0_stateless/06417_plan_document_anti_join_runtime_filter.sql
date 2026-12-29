-- The runtime filter of a `left anti` join drops the rows of the left input whose key is among the key values of the
-- right input: the join returns nothing for a row with a match. The join node says `"excludes": true` for such a
-- filter. A row with `NULL` in the key has no match, so on a key that can be `NULL` the node that applies the filter
-- says `"keeps_null": true`.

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

SELECT '-- the orders of the customers that are not blocked, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust", "excludes": true}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids"]}]}$plan$;
SELECT count(), sum(o_id) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_cust = b_cust;

SELECT '-- a key that can be `NULL`: the filter keeps the rows with `NULL`, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref;

SELECT '-- a filter node applies the filter';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"]},
  {"id": "f", "op": "filter", "input": "o", "condition": "o_id < 5000",
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["f", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;
SELECT count(), sum(o_id), countIf(o_ref IS NULL) FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref WHERE o_id < 5000;

SELECT '-- a `right anti` join returns the rows of its right input, so the filter is applied below the input 1';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "j", "op": "join", "inputs": ["b", "o"], "kind": "right", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;

SELECT '-- the filter drops rows before they come to the join';
SET log_comment = '06417_anti_join_filter_drops_rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust", "excludes": true}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders"]}]}$plan$;
SET log_comment = '';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['RuntimeFilterRowsChecked'] > 0, ProfileEvents['RuntimeFilterRowsPassed'] < ProfileEvents['RuntimeFilterRowsChecked']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06417_anti_join_filter_drops_rows' AND query LIKE 'RUN PLAN%';

-- The plans below show where the filter of a `read` node runs, and that follows these settings.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the step that makes the filter is above the right input of the join';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]}]}$plan$;

SELECT '-- the document of a query for which the server adds such a filter, on a key that cannot be `NULL`';
EXPLAIN plan_document = 1
SELECT o_id FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_cust = b_cust
SETTINGS enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- and on a key that can be `NULL`';
EXPLAIN plan_document = 1
SELECT o_id FROM t_doc_orders LEFT ANTI JOIN t_doc_blocked ON o_ref = b_ref
SETTINGS enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- only an anti join drops the rows that have a match';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust", "excludes": true}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a `left anti` join returns no rows of its right input, so the filter is not for the input 1';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "b_cust"}]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "o_cust", "excludes": true}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- an anti join returns the rows without a match, so a filter without `excludes` cannot drop them';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- with one more condition, a row with an equal key can be a row without a match';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust AND o_id > b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust", "excludes": true}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- without `keeps_null` the filter would drop the rows with `NULL`, which the join returns';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref"}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `keeps_null` is only for a key that can be `NULL`';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_cust"],
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust", "keeps_null": true}]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_cust"]},
  {"id": "j", "op": "join", "inputs": ["o", "b"], "kind": "left", "strictness": "anti", "on": "o_cust = b_cust",
   "build_runtime_filters": [{"id": "rf", "key": "b_cust", "excludes": true}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a plan for a cluster: the filter goes from the stage of the join to the stage of the read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"], "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["so", "sb"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"], "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_ref"]},
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_ref"]},
  {"id": "j", "op": "join", "inputs": ["so", "sb"], "kind": "left", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$;

SELECT '-- a plan for a cluster with the inputs of the join in the other order';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "b", "op": "read", "table": "t_doc_blocked", "columns": ["b_ref"], "mode": "parallel"},
  {"id": "sb", "op": "exchange", "input": "b", "kind": "shuffle", "keys": ["b_ref"]},
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_id", "o_ref"], "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_ref", "keeps_null": true}]},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_ref"]},
  {"id": "j", "op": "join", "inputs": ["sb", "so"], "kind": "right", "strictness": "anti", "on": "o_ref = b_ref",
   "build_runtime_filters": [{"id": "rf", "key": "b_ref", "excludes": true}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_id) AS ids", "countIf(o_ref IS NULL) AS without_ref"]}]}$plan$;

DROP TABLE t_doc_orders;
DROP TABLE t_doc_blocked;
