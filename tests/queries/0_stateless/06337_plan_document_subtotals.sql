-- An `aggregate` node of a plan document with `"grouping": "rollup"` or `"grouping": "cube"` also returns the rows of
-- the subtotals. Its field `aggregates` can have calls of `grouping` over its keys.

DROP TABLE IF EXISTS t_doc_sales;

CREATE TABLE t_doc_sales (s_id UInt64, s_region UInt8, s_kind UInt8, s_total UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_sales;
INSERT INTO t_doc_sales SELECT number, number % 2, number % 3, number FROM numbers(1000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- rollup with `grouping`, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["level ASC", "s_region ASC", "s_kind ASC"]}]}$plan$;
SELECT s_region, s_kind, sum(s_total) AS total, grouping(s_region, s_kind) AS level FROM t_doc_sales
GROUP BY ROLLUP(s_region, s_kind) ORDER BY level, s_region, s_kind;

SELECT '-- cube, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind"], "filter": "s_kind < 2"},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "cube",
   "aggregates": ["count() AS sales", "grouping(s_kind) AS all_kinds"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["s_region ASC", "s_kind ASC", "sales ASC", "all_kinds ASC"]}]}$plan$;
SELECT s_region, s_kind, count() AS sales, grouping(s_kind) AS all_kinds FROM t_doc_sales WHERE s_kind < 2
GROUP BY CUBE(s_region, s_kind) ORDER BY s_region, s_kind, sales, all_kinds;

SELECT '-- the document of a query with `ROLLUP`';
EXPLAIN plan_document = 1
SELECT s_region, s_kind, sum(s_total) AS total, grouping(s_kind) AS all_kinds FROM t_doc_sales GROUP BY s_region, s_kind WITH ROLLUP
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0,
    group_by_use_nulls = 0;

SELECT '-- nodes that are not correct';
-- An unknown kind of subtotals.
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_total"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["s_region"], "grouping": "sets",
   "aggregates": ["sum(s_total) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- two phases: each node makes the states of the groups, one node merges them and makes the subtotals';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "s_region ASC", "s_kind ASC"]}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"}]}$plan$;

DROP TABLE t_doc_sales;

-- ------------------------------------------------------------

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

SELECT '-- a cluster: each node groups its rows for each set, and one node merges the states';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_gs_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city", "day"], ["day"], []],
   "aggregates": ["count() AS sales", "sum(total) AS total", "grouping(city, day) AS level"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "city ASC", "day ASC"]}]}$plan$;

DROP TABLE t_gs_sales;
DROP TABLE t_gs_cities;

-- ------------------------------------------------------------

-- A row of a subtotal does not group by some of the keys. An `aggregate` node of a plan document with
-- `"use_nulls": true` shows such a key as `NULL`, and a node without the field shows the default value of the type.
-- The setting `group_by_use_nulls` has no effect on a document.

DROP TABLE IF EXISTS t_un_sales;

CREATE TABLE t_un_sales (city String, day UInt32, total UInt64) ENGINE = MergeTree ORDER BY (city, day);
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_un_sales;
INSERT INTO t_un_sales SELECT 'c' || toString(number % 2), intDiv(number, 2) % 2, number FROM numbers(8);

SELECT '-- ROLLUP with use_nulls and the setting off, then the query with the setting on';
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

SELECT '-- a cluster: ROLLUP in two phases with use_nulls and the setting off';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping": "rollup", "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

SELECT '-- a cluster: GROUPING SETS in two phases with use_nulls and the setting off';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_un_sales", "columns": ["city", "day", "total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["city", "day"], "grouping_sets": [["city"], ["day"]], "use_nulls": true,
   "aggregates": ["sum(total) AS total"], "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"},
  {"id": "s", "op": "sort", "input": "fa", "by": ["city ASC", "day ASC"]}]}$plan$;

DROP TABLE t_un_sales;
