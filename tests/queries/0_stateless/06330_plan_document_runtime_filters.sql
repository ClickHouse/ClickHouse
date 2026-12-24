-- A plan document can have runtime filters. A join makes a filter from the key values of one input, and a `read` or
-- `filter` node below its other input drops the rows whose key is not among these values. The document names both
-- places. The server does not move a filter: it checks that a row which the filter drops cannot be in the result.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_orders;
SYSTEM STOP MERGES t_doc_customers;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a read applies the filter, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT c_region, count(), sum(o_total) FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id
WHERE o_total > 500 AND c_region = 'r1' GROUP BY c_region;

SELECT '-- a filter node applies it below an aggregation by the key and a project that gives the key another name';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"]},
  {"id": "fo", "op": "filter", "input": "o", "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "ao", "op": "aggregate", "input": "fo", "keys": ["o_cust"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "po", "op": "project", "input": "ao", "columns": ["o_cust AS cust", "total"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_id < 3"},
  {"id": "j", "op": "join", "inputs": ["po", "c"], "on": "cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "p", "op": "project", "input": "j", "columns": ["c_id", "c_region", "total"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["c_id ASC"]}]}$plan$;
SELECT c_id, c_region, sum(o_total) FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id
WHERE c_id < 3 GROUP BY c_id, c_region ORDER BY c_id;

SELECT '-- a semi join makes the filter from its left input';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 995"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"], "apply_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "left", "strictness": "semi", "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders WHERE o_total > 995 AND o_cust IN (SELECT c_id FROM t_doc_customers);

SELECT '-- an inner join passes the key values on in the column that it compares with the key column';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "j1", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"},
  {"id": "p1", "op": "project", "input": "j1", "columns": ["c_id", "c_region", "o_total"]},
  {"id": "c2", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "p2", "op": "project", "input": "c2", "columns": ["c_id AS id_2"]},
  {"id": "j2", "op": "join", "inputs": ["p1", "p2"], "on": "c_id = id_2", "build_runtime_filters": [{"id": "rf", "key": "id_2"}]},
  {"id": "a", "op": "aggregate", "input": "j2", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT c_region, count() AS orders, sum(o_total) AS total
FROM t_doc_orders JOIN t_doc_customers AS c ON o_cust = c.c_id
JOIN (SELECT c_id AS id_2 FROM t_doc_customers WHERE c_region = 'r1') AS c2 ON c.c_id = id_2
WHERE o_total > 990 GROUP BY c_region SETTINGS enable_join_runtime_filters = 0;

SELECT '-- the filter drops rows before they come to the join';
SET log_comment = '06330_runtime_filter_drops_rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders"]}]}$plan$;
SET log_comment = '';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['RuntimeFilterRowsChecked'] > 0, ProfileEvents['RuntimeFilterRowsPassed'] < ProfileEvents['RuntimeFilterRowsChecked']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06330_runtime_filter_drops_rows' AND query LIKE 'RUN PLAN%';

-- The plans below show where the filter of a `read` node runs, and that follows these settings.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- the step that makes the filter is above the input of the join';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$;

SELECT '-- the document of a query for which the server adds a runtime filter';
EXPLAIN plan_document = 1
SELECT o_total, c_region FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id WHERE o_total > 500 AND c_region = 'r1'
SETTINGS enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- documents with a filter in a place where it can change the result';
-- A limit returns other rows when rows of its input are dropped.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "l", "op": "limit", "input": "o", "limit": 10},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["l", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A left join returns the rows of its left input that have no match.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "kind": "left", "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The join does not compare the two key columns.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_total = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The key column is not a key of the aggregation, so a group would get other values.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "apply_runtime_filters": [{"id": "rf", "key": "o_total"}]},
  {"id": "ao", "op": "aggregate", "input": "o", "keys": ["o_cust"], "aggregates": ["max(o_total) AS o_total"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["ao", "c"], "on": "o_total = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Another node also reads the rows of the node that applies the filter.
RUN PLAN $plan${"version": 1, "result": "j2", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "p2", "op": "project", "input": "o", "columns": ["o_cust AS cust_2"]},
  {"id": "j2", "op": "join", "inputs": ["p2", "j"], "on": "cust_2 = o_cust"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A function above the filter depends on the other rows that it gets.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "po", "op": "project", "input": "o", "columns": ["o_cust", "rowNumberInAllBlocks() AS n"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["po", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A window function above the filter depends on the other rows of its window.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "po", "op": "project", "input": "o", "columns": ["o_cust", "count() OVER () AS n"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["po", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A `fill` node adds rows between the rows that it gets.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "so", "op": "sort", "input": "o", "by": ["o_cust ASC"]},
  {"id": "fo", "op": "fill", "input": "so", "by": ["o_cust ASC WITH FILL"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["fo", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A left join returns rows in which its two columns are not equal, so it does not pass the key values on.
RUN PLAN $plan${"version": 1, "result": "j2", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j1", "op": "join", "inputs": ["o", "c"], "kind": "left", "on": "o_cust = c_id"},
  {"id": "p1", "op": "project", "input": "j1", "columns": ["c_id"]},
  {"id": "c2", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "p2", "op": "project", "input": "c2", "columns": ["c_id AS id_2"]},
  {"id": "j2", "op": "join", "inputs": ["p1", "p2"], "on": "c_id = id_2",
   "build_runtime_filters": [{"id": "rf", "key": "id_2"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- other incorrect documents';
-- No join makes the filter.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No node applies the filter.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A text of the document cannot apply a filter.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "__applyFilter('_plan_document_rf_rf', o_total)",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The two key columns have different types.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "pc", "op": "project", "input": "c", "columns": ["toUInt32(c_id) AS c_id_32"]},
  {"id": "j", "op": "join", "inputs": ["o", "pc"], "on": "o_cust = c_id_32",
   "build_runtime_filters": [{"id": "rf", "key": "c_id_32"}]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The key values pass through a join to a column of another type.
RUN PLAN $plan${"version": 1, "result": "j2", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "pc", "op": "project", "input": "c", "columns": ["toUInt32(c_id) AS c_id_32"]},
  {"id": "j1", "op": "join", "inputs": ["o", "pc"], "on": "o_cust = c_id_32"},
  {"id": "p1", "op": "project", "input": "j1", "columns": ["c_id_32"]},
  {"id": "c2", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "p2", "op": "project", "input": "c2", "columns": ["c_id AS id_2"]},
  {"id": "j2", "op": "join", "inputs": ["p1", "p2"], "on": "c_id_32 = id_2",
   "build_runtime_filters": [{"id": "rf", "key": "id_2"}]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- This algorithm does not read the right input to the end before the left input starts.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["o", "c"], "algorithm": "full_sorting_merge", "on": "o_cust = c_id",
   "build_runtime_filters": [{"id": "rf", "key": "c_id"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a plan for a cluster: the filter goes from the stage of the join to the stage of the read';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500", "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500", "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "so", "op": "exchange", "input": "o", "kind": "shuffle", "keys": ["o_cust"]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'", "mode": "parallel"},
  {"id": "sc", "op": "exchange", "input": "c", "kind": "shuffle", "keys": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["so", "sc"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$;

SELECT '-- a plan for a cluster: the join and the read are in one stage';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "o", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 500", "mode": "parallel",
   "apply_runtime_filters": [{"id": "rf", "key": "o_cust"}]},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"], "filter": "c_region = 'r1'"},
  {"id": "bc", "op": "exchange", "input": "c", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["o", "bc"], "on": "o_cust = c_id", "build_runtime_filters": [{"id": "rf", "key": "c_id"}]},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;
