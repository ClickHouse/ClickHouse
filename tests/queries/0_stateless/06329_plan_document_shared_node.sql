-- A node of a plan document can be an input of more than one node. Its rows are made one time: the plan of the
-- node saves them, and the other uses read the saved rows.

DROP TABLE IF EXISTS t_doc_orders;
DROP TABLE IF EXISTS t_doc_customers;

-- The optimizer estimates rows from the granules.
CREATE TABLE t_doc_orders (o_id UInt64, o_cust UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id
SETTINGS index_granularity = 1000, index_granularity_bytes = 0;
CREATE TABLE t_doc_customers (c_id UInt64, c_region String) ENGINE = MergeTree ORDER BY c_id;
INSERT INTO t_doc_orders SELECT number, number % 100, number % 1000 FROM numbers(10000);
INSERT INTO t_doc_customers SELECT number, 'r' || toString(number % 5) FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the node `big` is an input of two nodes, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "d", "op": "distinct", "input": "keys"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "jc", "op": "join", "inputs": ["c", "d"], "kind": "inner", "on": "c_id = big_cust"},
  {"id": "pc", "op": "project", "input": "jc", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["pc", "big"], "kind": "inner", "on": "c_id = o_cust"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["c_region"], "aggregates": ["count() AS orders", "sum(o_total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["c_region ASC"]}]}$plan$;
SELECT c_region, count(), sum(o_total) FROM t_doc_orders JOIN t_doc_customers ON o_cust = c_id
WHERE o_total > 990 GROUP BY c_region ORDER BY c_region;

SELECT '-- a node that is an input of three nodes, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "k1", "op": "project", "input": "big", "columns": ["o_cust AS cust_1"]},
  {"id": "d1", "op": "distinct", "input": "k1"},
  {"id": "k2", "op": "project", "input": "big", "columns": ["o_cust AS cust_2"]},
  {"id": "d2", "op": "distinct", "input": "k2"},
  {"id": "jd", "op": "join", "inputs": ["d1", "d2"], "kind": "inner", "on": "cust_1 = cust_2"},
  {"id": "j", "op": "join", "inputs": ["jd", "big"], "kind": "inner", "on": "cust_1 = o_cust"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_doc_orders WHERE o_total > 990;

-- The plans below show where the filter of a `read` node runs, and that follows these settings.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, enable_join_runtime_filters = 1;

SELECT '-- the plan saves the rows below the right input of the join `j` and reads them below its left input';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "d", "op": "distinct", "input": "keys"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "jc", "op": "join", "inputs": ["c", "d"], "kind": "inner", "on": "c_id = big_cust"},
  {"id": "pc", "op": "project", "input": "jc", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["pc", "big"], "kind": "inner", "on": "c_id = o_cust"}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "d", "op": "distinct", "input": "keys"},
  {"id": "c", "op": "read", "table": "t_doc_customers", "columns": ["c_id", "c_region"]},
  {"id": "jc", "op": "join", "inputs": ["c", "d"], "kind": "inner", "on": "c_id = big_cust"},
  {"id": "pc", "op": "project", "input": "jc", "columns": ["c_id", "c_region"]},
  {"id": "j", "op": "join", "inputs": ["pc", "big"], "kind": "inner", "on": "c_id = o_cust"}]}$plan$;

SELECT '-- the document of a query with a correlated subquery: the rows of `o1` are an input of two nodes';
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_orders AS o1
WHERE o1.o_total > 990 AND EXISTS (SELECT 1 FROM t_doc_orders AS o2 WHERE o2.o_cust = o1.o_cust AND o2.o_id != o1.o_id)
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    correlated_subqueries_use_in_memory_buffer = 1, correlated_subqueries_default_join_kind = 'right',
    query_plan_convert_join_to_in = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1,
    query_plan_merge_filters = 1, query_plan_filter_push_down = 1, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_merge_filter_into_join_condition = 1;

SELECT '-- shared nodes that are not correct';
-- A join with this algorithm reads its two inputs at the same time, so the rows are not all saved before the read.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "j", "op": "join", "inputs": ["keys", "big"], "kind": "inner", "on": "big_cust = o_cust",
   "algorithm": "full_sorting_merge"}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A plan for a cluster.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- Exchanges cost nothing, so a plan that splits the work is always the best one.
SET param__internal_cascades_cost_config = '{"network_weight": 0, "sequential_weight": 0, "exchange_fixed_overhead": 0, "task_start_overhead": 0}';

SELECT '-- a distributed plan reads the rows of `o1` two times from one exchange, and its document has a copy of the nodes for each use';
SELECT count() FROM t_doc_orders AS o1
WHERE o1.o_total > 990 AND EXISTS (SELECT 1 FROM t_doc_orders AS o2 WHERE o2.o_cust = o1.o_cust AND o2.o_id != o1.o_id)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, max_rows_to_group_by = 0,
    enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    correlated_subqueries_use_in_memory_buffer = 1, correlated_subqueries_default_join_kind = 'right',
    query_plan_convert_join_to_in = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1,
    query_plan_merge_filters = 1, query_plan_filter_push_down = 1, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_merge_filter_into_join_condition = 1;
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_orders AS o1
WHERE o1.o_total > 990 AND EXISTS (SELECT 1 FROM t_doc_orders AS o2 WHERE o2.o_cust = o1.o_cust AND o2.o_id != o1.o_id)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, max_rows_to_group_by = 0,
    enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    correlated_subqueries_use_in_memory_buffer = 1, correlated_subqueries_default_join_kind = 'right',
    query_plan_convert_join_to_in = 0, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1,
    query_plan_merge_filters = 1, query_plan_filter_push_down = 1, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_merge_filter_into_join_condition = 1;

SELECT '-- shared nodes in a plan for a cluster';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust", "o_total"], "filter": "o_total > 990"},
  {"id": "keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "j", "op": "join", "inputs": ["keys", "big"], "kind": "inner", "on": "big_cust = o_cust"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- One use is in the plan of a set.
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "big", "op": "read", "table": "t_doc_orders", "columns": ["o_cust"], "filter": "o_total > 990"},
  {"id": "__plan_set_keys", "op": "project", "input": "big", "columns": ["o_cust AS big_cust"]},
  {"id": "f", "op": "filter", "input": "big", "condition": "o_cust IN __plan_set_keys", "sets": ["__plan_set_keys"]},
  {"id": "c", "op": "project", "input": "f", "columns": ["o_cust"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- A cycle.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "a", "op": "filter", "input": "b", "condition": "1"},
  {"id": "b", "op": "filter", "input": "a", "condition": "1"},
  {"id": "r", "op": "filter", "input": "a", "condition": "1"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_orders;
DROP TABLE t_doc_customers;

-- ------------------------------------------------------------

-- A node of a plan document that is an input of more than one node makes its rows one time. One use saves the rows,
-- and each other use reads the saved rows. A use that reads them must not get a part of the rows, so the node must be
-- the right input of the join above both uses, with only `project` nodes between them.

DROP TABLE IF EXISTS t_doc_shared;
DROP TABLE IF EXISTS t_doc_shared_empty;

CREATE TABLE t_doc_shared (n UInt64, x UInt8) ENGINE = MergeTree ORDER BY n;
CREATE TABLE t_doc_shared_empty (y UInt8) ENGINE = MergeTree ORDER BY y;
INSERT INTO t_doc_shared SELECT number, 1 FROM numbers(1000);

SELECT '-- a limit above the use that reads the saved rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "lim", "op": "limit", "input": "r", "limit": 1},
  {"id": "l", "op": "project", "input": "lim", "columns": ["n AS ln", "x AS lx"]},
  {"id": "r2", "op": "project", "input": "r", "columns": ["n AS rn", "x AS rx"]},
  {"id": "j", "op": "join", "inputs": ["l", "r2"], "kind": "inner", "on": "lx = rx"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- a limit above the use that saves the rows: the other use would read the rows that came before the limit';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "l", "op": "project", "input": "r", "columns": ["n AS ln", "x AS lx"]},
  {"id": "lim", "op": "limit", "input": "r", "limit": 1},
  {"id": "r2", "op": "project", "input": "lim", "columns": ["n AS rn", "x AS rx"]},
  {"id": "j", "op": "join", "inputs": ["l", "r2"], "kind": "inner", "on": "lx = rx"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a join with an empty right input does not read its left input, which saves the rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_shared", "columns": ["n", "x"]},
  {"id": "e", "op": "read", "table": "t_doc_shared_empty", "columns": ["y"]},
  {"id": "l", "op": "project", "input": "r", "columns": ["n AS ln", "x AS lx"]},
  {"id": "j2", "op": "join", "inputs": ["r", "e"], "kind": "inner", "on": "x = y"},
  {"id": "j", "op": "join", "inputs": ["l", "j2"], "kind": "left", "on": "lx = x"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_shared;
DROP TABLE t_doc_shared_empty;
