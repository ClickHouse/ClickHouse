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

SELECT '-- two phases: each node makes the states of the groups, one node merges them and makes the subtotals';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "final",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "s", "op": "sort", "input": "fa", "by": ["level ASC", "s_region ASC", "s_kind ASC"]}]}$plan$;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "final",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_region", "s_kind", "s_total"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "input": "r", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "partial",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "keys": ["s_region", "s_kind"], "grouping": "rollup", "phase": "final",
   "aggregates": ["sum(s_total) AS total", "grouping(s_region, s_kind) AS level"]}]}$plan$;

DROP TABLE t_doc_sales;
