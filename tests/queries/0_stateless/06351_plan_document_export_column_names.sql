-- The document gives each column of the plan a name. A name that it makes with a number, such as `plus_1`, must
-- not be equal to the name of a table column or to a name from the query: two columns with one name would be one
-- column in the document.

DROP TABLE IF EXISTS t_doc_names;
CREATE TABLE t_doc_names (v UInt64, plus_1 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_doc_names SELECT number, number * 10 FROM numbers(1, 2);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a table column has the name that the expression `v + 1` would get';
SELECT v + 1, plus_1 FROM t_doc_names ORDER BY v;
EXPLAIN plan_document = 1 SELECT v + 1, plus_1 FROM t_doc_names ORDER BY v
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
RUN PLAN $plan${"version": 1, "result": "project_4", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"]},
  {"id": "sort_2", "op": "sort", "input": "read_1", "by": ["v ASC"]},
  {"id": "project_3", "op": "project", "input": "sort_2", "columns": ["v + 1 AS plus_2", "plus_1"]},
  {"id": "project_4", "op": "project", "input": "project_3", "columns": ["plus_2 AS `plus(v, 1)`", "plus_1"]}]}$plan$;

SELECT '-- a name from the query is the name that the expression `v + 1` would get';
SELECT v + 1, v * 2 AS plus_1 FROM t_doc_names ORDER BY v;
EXPLAIN plan_document = 1 SELECT v + 1, v * 2 AS plus_1 FROM t_doc_names ORDER BY v
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
RUN PLAN $plan${"version": 1, "result": "project_4", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_names", "columns": ["v"]},
  {"id": "sort_2", "op": "sort", "input": "read_1", "by": ["v ASC"]},
  {"id": "project_3", "op": "project", "input": "sort_2", "columns": ["v + 1 AS plus_2", "v * 2 AS plus_1"]},
  {"id": "project_4", "op": "project", "input": "project_3", "columns": ["plus_2 AS `plus(v, 1)`", "plus_1"]}]}$plan$;

SELECT '-- a read uses the table column `plus_1` only in `PREWHERE`, after the expression `v + 1` of another read';
-- Each of the two reads gives the row `2`, so the order of the rows of the `UNION ALL` does not change the output.
SELECT v + 1 FROM t_doc_names WHERE v = 1 UNION ALL SELECT v FROM t_doc_names PREWHERE plus_1 > 10;
EXPLAIN plan_document = 1 SELECT v + 1 FROM t_doc_names WHERE v = 1 UNION ALL SELECT v FROM t_doc_names PREWHERE plus_1 > 10
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
RUN PLAN $plan${"version": 1, "result": "project_7", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_names", "columns": ["v"], "filter": "v = 1"},
  {"id": "project_2", "op": "project", "input": "read_1", "columns": ["v + 1 AS plus_2"]},
  {"id": "read_3", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "filter": "plus_1 > 10"},
  {"id": "project_4", "op": "project", "input": "read_3", "columns": ["v"]},
  {"id": "project_5", "op": "project", "input": "project_4", "columns": ["v AS plus_2"]},
  {"id": "union_6", "op": "union", "inputs": ["project_2", "project_5"]},
  {"id": "project_7", "op": "project", "input": "union_6", "columns": ["plus_2 AS `plus(v, 1)`"]}]}$plan$;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the number of keys the aggregation stays on one server.
SET max_rows_to_group_by = 0;

SELECT '-- the plan of a set of a document has the name `sum_1`, which the expression `sum(plus_1)` of that plan would get';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "filter": "v IN (__plan_set_g)", "sets": ["__plan_set_g"]},
  {"id": "sr", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "mode": "parallel"},
  {"id": "ss", "op": "exchange", "input": "sr", "kind": "shuffle", "keys": ["v"]},
  {"id": "sa", "op": "aggregate", "input": "ss", "keys": ["v"], "aggregates": ["sum(plus_1) AS sum_1"]},
  {"id": "sf", "op": "filter", "input": "sa", "condition": "sum_1 > 10"},
  {"id": "sp", "op": "project", "input": "sf", "columns": ["v"]},
  {"id": "__plan_set_g", "op": "exchange", "input": "sp", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["v"], "aggregates": ["max(plus_1) AS max_1"]}]}$plan$;

SELECT '-- the document of that plan';
-- The plan of each node of a document comes from the planner, so these settings change the steps that the export sees.
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "filter": "v IN (__plan_set_g)", "sets": ["__plan_set_g"]},
  {"id": "sr", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "mode": "parallel"},
  {"id": "ss", "op": "exchange", "input": "sr", "kind": "shuffle", "keys": ["v"]},
  {"id": "sa", "op": "aggregate", "input": "ss", "keys": ["v"], "aggregates": ["sum(plus_1) AS sum_1"]},
  {"id": "sf", "op": "filter", "input": "sa", "condition": "sum_1 > 10"},
  {"id": "sp", "op": "project", "input": "sf", "columns": ["v"]},
  {"id": "__plan_set_g", "op": "exchange", "input": "sp", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["v"], "aggregates": ["max(plus_1) AS max_1"]}]}$plan$;

SELECT '-- that document gives the rows of the plan';
RUN PLAN $plan${"version": 1, "result": "project_12", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "filter": "v IN (__plan_set_project_10)", "sets": ["__plan_set_project_10"]},
  {"id": "read_2", "op": "read", "table": "t_doc_names", "columns": ["v", "plus_1"], "mode": "parallel"},
  {"id": "exchange_3", "op": "exchange", "input": "read_2", "kind": "shuffle", "keys": ["v"]},
  {"id": "aggregate_4", "op": "aggregate", "input": "exchange_3", "keys": ["v"], "aggregates": ["sum(plus_1) AS sum_2"]},
  {"id": "project_5", "op": "project", "input": "aggregate_4", "columns": ["v", "sum_2 AS sum_1"]},
  {"id": "filter_6", "op": "filter", "input": "project_5", "condition": "sum_1 > 10"},
  {"id": "project_7", "op": "project", "input": "filter_6", "columns": ["v"]},
  {"id": "exchange_8", "op": "exchange", "input": "project_7", "kind": "gather"},
  {"id": "project_9", "op": "project", "input": "exchange_8", "columns": ["v AS v_2"]},
  {"id": "__plan_set_project_10", "op": "project", "input": "project_9", "columns": ["v_2 AS v"]},
  {"id": "aggregate_11", "op": "aggregate", "input": "read_1", "keys": ["v"], "aggregates": ["max(plus_1) AS max_2"]},
  {"id": "project_12", "op": "project", "input": "aggregate_11", "columns": ["v", "max_2 AS max_1"]}]}$plan$;

DROP TABLE t_doc_names;
