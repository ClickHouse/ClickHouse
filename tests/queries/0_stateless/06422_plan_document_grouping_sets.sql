-- An `aggregate` node of a plan document with `grouping_sets` groups the rows one time for each set of keys, as
-- `GROUP BY GROUPING SETS` does.

DROP TABLE IF EXISTS t_gs_sales;
DROP TABLE IF EXISTS t_gs_cities;

CREATE TABLE t_gs_sales (city String, day UInt32, total UInt64) ENGINE = MergeTree ORDER BY (city, day);
CREATE TABLE t_gs_cities (name String) ENGINE = MergeTree ORDER BY name;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_gs_sales;
INSERT INTO t_gs_sales SELECT 'c' || toString(number % 3), number % 4, number FROM numbers(1200);
INSERT INTO t_gs_cities VALUES ('c1');

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET group_by_use_nulls = 0;

SELECT '-- three sets and the function grouping, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;
SELECT city, day, count(), sum(total), grouping(city, day) AS level
FROM t_gs_sales GROUP BY GROUPING SETS ((city, day), (day), ()) ORDER BY level, city, day;

SELECT '-- the keys of the sets can be expressions, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["day % 2", "city"], "grouping_sets": [["day % 2"], ["city"]],
   "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["total ASC"]}]}$plan$;
SELECT day % 2, city, sum(total) AS total FROM t_gs_sales GROUP BY GROUPING SETS ((day % 2), (city)) ORDER BY total;

SELECT '-- the document of a query with GROUPING SETS';
EXPLAIN plan_document = 1
SELECT city, day, sum(total), grouping(city) AS level FROM t_gs_sales GROUP BY GROUPING SETS ((day), (city, day), ())
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- the document of a document';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;

SELECT '-- grouping sets that are not correct';
-- A key of a set is not a key of the node.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city"], "grouping_sets": [["city"], ["day"]],
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The keys of the node are not in the order of their first use in the sets.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["day"], ["city", "day"]],
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No set has the key `day` of the node.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], []],
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- `grouping` and `grouping_sets` in one node.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city"], "grouping": "rollup", "grouping_sets": [["city"], []],
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A set is not an array.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city"], "grouping_sets": ["city"],
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A runtime filter below the node: the row of the set without keys is made from the rows of all cities, so it would
-- get another value.
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "total"], "apply_runtime_filters": [{"id": "rf", "key": "city"}]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city"], "grouping_sets": [["city"], []], "aggregates": ["sum(total) AS total"]},
  {"id": "c", "op": "read", "table": "t_gs_cities", "columns": ["name"]},
  {"id": "j", "op": "join", "inputs": ["a", "c"], "kind": "inner", "on": "city = name",
   "build_runtime_filters": [{"id": "rf", "key": "name"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

SELECT '-- a cluster: each node groups its rows for each set, and one node merges the states';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "final"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "final"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;

DROP TABLE t_gs_sales;
DROP TABLE t_gs_cities;
