-- A `read`, `filter` or `project` node of a plan document can use one value that another plan of the document makes:
-- a scalar. The node names the root node of that plan in `scalars` and uses its id as the name of the value. The
-- server runs the plan of the scalar before it plans the node, as it runs a scalar subquery of a query.

DROP TABLE IF EXISTS t_scalar_orders;
DROP TABLE IF EXISTS t_scalar_limits;

CREATE TABLE t_scalar_orders (o_id UInt64, o_group UInt64, o_total UInt64) ENGINE = MergeTree ORDER BY o_id;
CREATE TABLE t_scalar_limits (l_group UInt64, l_limit UInt64) ENGINE = MergeTree ORDER BY l_group;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_scalar_orders;
SYSTEM STOP MERGES t_scalar_limits;
INSERT INTO t_scalar_orders SELECT number, number % 50, number % 1000 FROM numbers(10000);
INSERT INTO t_scalar_limits SELECT number, number * 100 FROM numbers(10);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a scalar in an expression of the filter of a read, then the same query';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "all", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"]},
  {"id": "__plan_scalar_avg_total", "op": "aggregate", "input": "all", "aggregates": ["avg(o_total) AS a"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_total > 1.5 * __plan_scalar_avg_total",
   "scalars": ["__plan_scalar_avg_total"]},
  {"id": "r", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_scalar_orders WHERE o_total > 1.5 * (SELECT avg(o_total) FROM t_scalar_orders);

SELECT '-- a filter node and a project node name one scalar, then the same query';
-- A read of overlapping ranges would count the rows of a granule two times.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET log_comment = '06425_scalar_of_two_nodes';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "all", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"]},
  {"id": "__plan_scalar_grand", "op": "aggregate", "input": "all", "aggregates": ["sum(o_total) AS s"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_group", "o_total"]},
  {"id": "sums", "op": "aggregate", "input": "o", "keys": ["o_group"], "aggregates": ["sum(o_total) AS total"]},
  {"id": "f", "op": "filter", "input": "sums", "condition": "total > __plan_scalar_grand / 50 AND o_group % 5 = 0", "scalars": ["__plan_scalar_grand"]},
  {"id": "p", "op": "project", "input": "f", "columns": ["o_group", "round(100 * total / __plan_scalar_grand, 3) AS share"],
   "scalars": ["__plan_scalar_grand"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["o_group ASC"]}]}$plan$;
SET log_comment = '';
SELECT o_group, round(100 * sum(o_total) / (SELECT sum(o_total) FROM t_scalar_orders), 3) AS share
FROM t_scalar_orders GROUP BY o_group
HAVING sum(o_total) > (SELECT sum(o_total) FROM t_scalar_orders) / 50 AND o_group % 5 = 0
ORDER BY o_group;

SELECT '-- the plan of that scalar ran one time: it read the 10000 orders, and the plan of the result read them one time';
SYSTEM FLUSH LOGS query_log;
SELECT read_rows
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment = '06425_scalar_of_two_nodes' AND query LIKE 'RUN PLAN%';

SELECT '-- a plan without rows gives NULL, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "__plan_scalar_none", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_id > 1000000"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_id", "__plan_scalar_none AS value", "toTypeName(__plan_scalar_none) AS type"],
   "scalars": ["__plan_scalar_none"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["o_id ASC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2}]}$plan$;
SELECT o_id, (SELECT o_total FROM t_scalar_orders WHERE o_id > 1000000) AS value, toTypeName(value) AS type
FROM t_scalar_orders ORDER BY o_id LIMIT 2;

SELECT '-- the plan of a scalar uses another scalar and a set, then the same query';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "__plan_set_groups", "op": "read", "table": "t_scalar_limits", "columns": ["l_group"], "filter": "l_group < 5"},
  {"id": "big", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"],
   "filter": "o_total > __plan_scalar_lim AND o_group IN __plan_set_groups", "scalars": ["__plan_scalar_lim"], "sets": ["__plan_set_groups"]},
  {"id": "__plan_scalar_min_big", "op": "aggregate", "input": "big", "aggregates": ["min(o_total) AS m"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id", "o_total"], "filter": "o_total = __plan_scalar_min_big",
   "scalars": ["__plan_scalar_min_big"]},
  {"id": "r", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_id) AS ids"]}]}$plan$;
SELECT count(), sum(o_id) FROM t_scalar_orders
WHERE o_total =
(
    SELECT min(o_total) FROM t_scalar_orders
    WHERE o_total > (SELECT l_limit FROM t_scalar_limits WHERE l_group = 3)
        AND o_group IN (SELECT l_group FROM t_scalar_limits WHERE l_group < 5)
);

SELECT '-- a node of the plan of a scalar is also an input of the plan of the result, then the same query';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"]},
  {"id": "__plan_scalar_max_total", "op": "aggregate", "input": "o", "aggregates": ["max(o_total) AS m"]},
  {"id": "f", "op": "filter", "input": "o", "condition": "o_total = __plan_scalar_max_total", "scalars": ["__plan_scalar_max_total"]},
  {"id": "r", "op": "aggregate", "input": "f", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_scalar_orders WHERE o_total = (SELECT max(o_total) FROM t_scalar_orders);

SELECT '-- a value that is an array, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group < 3"},
  {"id": "ga", "op": "aggregate", "input": "l", "aggregates": ["groupArray(l_limit) AS a"]},
  {"id": "__plan_scalar_arr", "op": "project", "input": "ga", "columns": ["arraySort(a) AS sorted"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "has(__plan_scalar_arr, o_id)", "scalars": ["__plan_scalar_arr"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_id", "__plan_scalar_arr", "toTypeName(__plan_scalar_arr) AS type"], "scalars": ["__plan_scalar_arr"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["o_id ASC"]}]}$plan$;
SELECT o_id, (SELECT arraySort(groupArray(l_limit)) FROM t_scalar_limits WHERE l_group < 3) AS arr, toTypeName(arr) AS type
FROM t_scalar_orders WHERE has(arr, o_id) ORDER BY o_id;

-- With a condition in `PREWHERE`, the plan shows the condition in the read and not in a filter step.
SET optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT '-- the plan of the result has no step of the plan of the scalar';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "all", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"]},
  {"id": "__plan_scalar_avg_total", "op": "aggregate", "input": "all", "aggregates": ["avg(o_total) AS a"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_total > 1.5 * __plan_scalar_avg_total",
   "scalars": ["__plan_scalar_avg_total"]},
  {"id": "r", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;

SELECT '-- the document of a plan has the value of the scalar, and not its plan. A column that is only the value has the id as its name';
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "o_id < __plan_scalar_lim", "scalars": ["__plan_scalar_lim"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["o_id", "__plan_scalar_lim", "o_id + __plan_scalar_lim AS next"], "scalars": ["__plan_scalar_lim"]}]}$plan$;

SELECT '-- scalars that are not correct';
-- The plan of the scalar returns more than one row.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_scalar_many", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "o_total > __plan_scalar_many",
   "scalars": ["__plan_scalar_many"]}]}$plan$; -- { serverError INCORRECT_RESULT_OF_SCALAR_SUBQUERY }
-- The plan of the scalar returns two columns.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_scalar_pair", "op": "read", "table": "t_scalar_limits", "columns": ["l_group", "l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "o_total > __plan_scalar_pair.2",
   "scalars": ["__plan_scalar_pair"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No node has the id.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "o_total > __plan_scalar_lim",
   "scalars": ["__plan_scalar_lim"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No expression of the node uses the value.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_id"], "filter": "o_total > 300",
   "scalars": ["__plan_scalar_lim"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Only a `read`, `filter` or `project` node has the field.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"]},
  {"id": "a", "op": "aggregate", "input": "o", "aggregates": ["countIf(o_total > __plan_scalar_lim) AS orders"],
   "scalars": ["__plan_scalar_lim"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The plan of the scalar uses the node that uses the scalar.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_total > __plan_scalar_top",
   "scalars": ["__plan_scalar_top"]},
  {"id": "__plan_scalar_top", "op": "aggregate", "input": "o", "aggregates": ["max(o_total) AS m"]},
  {"id": "r", "op": "aggregate", "input": "o", "aggregates": ["count() AS orders"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The id of the scalar is also a column of the table.
DROP TABLE IF EXISTS t_scalar_same_name;
CREATE TABLE t_scalar_same_name (o_id UInt64, __plan_scalar_lim UInt64) ENGINE = MergeTree ORDER BY o_id;
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_same_name", "columns": ["o_id"], "filter": "o_id > __plan_scalar_lim",
   "scalars": ["__plan_scalar_lim"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_scalar_same_name;
-- The id of the scalar is also a column of the input.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "__plan_scalar_total", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_group", "o_total"]},
  {"id": "sums", "op": "aggregate", "input": "o", "keys": ["o_group"], "aggregates": ["sum(o_total) AS __plan_scalar_total"]},
  {"id": "f", "op": "filter", "input": "sums", "condition": "o_group > __plan_scalar_total",
   "scalars": ["__plan_scalar_total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- the plan of the scalar and the plan of the result are plans for a cluster, then the same query';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "all", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "mode": "parallel"},
  {"id": "ga", "op": "exchange", "input": "all", "kind": "gather"},
  {"id": "__plan_scalar_avg_total", "op": "aggregate", "input": "ga", "aggregates": ["avg(o_total) AS a"]},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_total > 1.5 * __plan_scalar_avg_total",
   "scalars": ["__plan_scalar_avg_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_scalar_orders WHERE o_total > 1.5 * (SELECT avg(o_total) FROM t_scalar_orders);

SELECT '-- the plan of the scalar is a plan for one node, and the plan of the result is a plan for a cluster';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "__plan_scalar_lim", "op": "read", "table": "t_scalar_limits", "columns": ["l_limit"], "filter": "l_group = 3"},
  {"id": "o", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "filter": "o_total > __plan_scalar_lim",
   "scalars": ["__plan_scalar_lim"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "o", "kind": "gather"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS orders", "sum(o_total) AS total"]}]}$plan$;
SELECT count(), sum(o_total) FROM t_scalar_orders WHERE o_total > (SELECT l_limit FROM t_scalar_limits WHERE l_group = 3);

SELECT '-- the plan of the scalar is a plan for a cluster, and the plan of the result is a plan for one node';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "all", "op": "read", "table": "t_scalar_orders", "columns": ["o_total"], "mode": "parallel"},
  {"id": "ga", "op": "exchange", "input": "all", "kind": "gather"},
  {"id": "__plan_scalar_avg_total", "op": "aggregate", "input": "ga", "aggregates": ["avg(o_total) AS a"]},
  {"id": "l", "op": "read", "table": "t_scalar_limits", "columns": ["l_group", "l_limit"], "filter": "l_limit < __plan_scalar_avg_total",
   "scalars": ["__plan_scalar_avg_total"]},
  {"id": "s", "op": "sort", "input": "l", "by": ["l_group ASC"]}]}$plan$;
SELECT l_group, l_limit FROM t_scalar_limits WHERE l_limit < (SELECT avg(o_total) FROM t_scalar_orders) ORDER BY l_group;

DROP TABLE t_scalar_orders;
DROP TABLE t_scalar_limits;
