-- A row of a subtotal does not group by some of the keys. An `aggregate` node of a plan document with
-- `"use_nulls": true` shows such a key as `NULL`, and a node without the field shows the default value of the type.
-- The setting `group_by_use_nulls` has no effect on a document.

DROP TABLE IF EXISTS t_un_sales;

CREATE TABLE t_un_sales (city String, day UInt32, total UInt64) ENGINE = MergeTree ORDER BY (city, day);
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_un_sales;
INSERT INTO t_un_sales SELECT 'c' || toString(number % 2), intDiv(number, 2) % 2, number FROM numbers(8);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- ROLLUP with use_nulls and the setting off, then the query with the setting on';
SET group_by_use_nulls = 0;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping": "rollup", "use_nulls": true,
   "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["city ASC", "day ASC"]}]}$plan$;
SELECT city, day, sum(total) FROM t_un_sales GROUP BY city, day WITH ROLLUP ORDER BY city, day SETTINGS group_by_use_nulls = 1;

SELECT '-- ROLLUP without use_nulls and the setting on, then the query with the setting off';
SET group_by_use_nulls = 1;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping": "rollup", "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["city ASC", "day ASC", "total ASC"]}]}$plan$;
SELECT city, day, sum(total) AS total FROM t_un_sales GROUP BY city, day WITH ROLLUP ORDER BY city, day, total
SETTINGS group_by_use_nulls = 0;

SELECT '-- CUBE with use_nulls and the setting off, then the query with the setting on';
SET group_by_use_nulls = 0;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping": "cube", "use_nulls": true,
   "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["city ASC", "day ASC"]}]}$plan$;
SELECT city, day, sum(total) FROM t_un_sales GROUP BY city, day WITH CUBE ORDER BY city, day SETTINGS group_by_use_nulls = 1;

SELECT '-- GROUPING SETS with use_nulls and the setting off, then the query with the setting on';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["city ASC", "day ASC"]}]}$plan$;
SELECT city, day, sum(total) FROM t_un_sales GROUP BY GROUPING SETS ((city), (day)) ORDER BY city, day
SETTINGS group_by_use_nulls = 1;

SELECT '-- GROUPING SETS without use_nulls and the setting on, then the query with the setting off';
SET group_by_use_nulls = 1;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]],
   "aggregates": ["sum(total) AS total"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["city ASC", "day ASC", "total ASC"]}]}$plan$;
SELECT city, day, sum(total) AS total FROM t_un_sales GROUP BY GROUPING SETS ((city), (day)) ORDER BY city, day, total
SETTINGS group_by_use_nulls = 0;

SELECT '-- the documents of queries with the setting on: ROLLUP, CUBE, GROUPING SETS';
SET group_by_use_nulls = 1;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
EXPLAIN plan_document = 1 SELECT city, day, sum(total) FROM t_un_sales GROUP BY city, day WITH ROLLUP;
EXPLAIN plan_document = 1 SELECT city, day, sum(total) FROM t_un_sales GROUP BY city, day WITH CUBE;
EXPLAIN plan_document = 1 SELECT city, day, sum(total) FROM t_un_sales GROUP BY GROUPING SETS ((city), (day));

SELECT '-- the document of a query with the setting off';
SET group_by_use_nulls = 0;
EXPLAIN plan_document = 1 SELECT city, day, sum(total) FROM t_un_sales GROUP BY city, day WITH ROLLUP;

SELECT '-- use_nulls without subtotals';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["city"], "use_nulls": true,
   "aggregates": ["sum(total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

SELECT '-- a cluster: ROLLUP in two phases with use_nulls and the setting off';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping": "rollup", "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["city", "day"], "grouping": "rollup", "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "final"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

SELECT '-- a cluster: GROUPING SETS in two phases with use_nulls and the setting off';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "final"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "final"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

DROP TABLE t_un_sales;
