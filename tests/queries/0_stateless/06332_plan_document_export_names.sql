-- A name in an expression of a node of a plan document is a column of the node's input. A column that the same node
-- returns under the name of an input column does not hide that input column.

DROP TABLE IF EXISTS t_doc_pairs;

CREATE TABLE t_doc_pairs (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_doc_pairs VALUES (1, 10), (2, 20);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- project: a new column uses an input column whose name another column takes';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a + 1 AS c"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a"]}]}$plan$;

SELECT '-- project: two columns change names';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a AS b"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a"]}]}$plan$;

SELECT '-- aggregate: an aggregate takes the name of an input column that another aggregate uses';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "g", "op": "aggregate", "input": "r", "keys": [], "aggregates": ["sum(b) AS a", "max(a) AS m"]}]}$plan$;

SELECT '-- the same on a cluster';
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"], "mode": "parallel"},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a + 1 AS c"]},
  {"id": "x", "op": "exchange", "input": "p", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "x", "by": ["a"]}]}$plan$;

DROP TABLE t_doc_pairs;

-- ------------------------------------------------------------

-- The document gives each column of the plan a name. A name that it makes with a number, such as `plus_1`, must
-- not be equal to the name of a table column or to a name from the query: two columns with one name would be one
-- column in the document.

DROP TABLE IF EXISTS t_doc_names;
CREATE TABLE t_doc_names (v UInt64, plus_1 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_doc_names SELECT number, number * 10 FROM numbers(1, 2);

SELECT '-- a table column has the name that the expression `v + 1` would get';
EXPLAIN plan_document = 1 SELECT v + 1, plus_1 FROM t_doc_names ORDER BY v
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a name from the query is the name that the expression `v + 1` would get';
EXPLAIN plan_document = 1 SELECT v + 1, v * 2 AS plus_1 FROM t_doc_names ORDER BY v
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a read uses the table column `plus_1` only in `PREWHERE`, after the expression `v + 1` of another read';
EXPLAIN plan_document = 1 SELECT v + 1 FROM t_doc_names WHERE v = 1 UNION ALL SELECT v FROM t_doc_names PREWHERE plus_1 > 10
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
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

-- ------------------------------------------------------------

-- An expression of a document names the set of an `IN` by the id of a node. The exporter must not give a node an id that
-- is also the name of a column, of a result or of an argument of a lambda: the server refuses such a document.

SET optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

DROP TABLE IF EXISTS document_ids;
CREATE TABLE document_ids (x UInt64, __plan_set_2 UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids VALUES (1, 1), (2, 1);
DROP TABLE IF EXISTS document_ids_only_x;
CREATE TABLE document_ids_only_x (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids_only_x VALUES (1);

SELECT '-- a column of the input';
EXPLAIN plan_document = 1
SELECT __plan_set_2, __plan_set_2 IN (SELECT x FROM document_ids) AS found FROM document_ids;

SELECT '-- a column of the table that the query does not read';
EXPLAIN plan_document = 1
SELECT x FROM document_ids WHERE x IN (SELECT x FROM document_ids_only_x) ORDER BY x;

SELECT '-- a column of the result';
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS __plan_set_2 FROM document_ids_only_x;

SELECT '-- an argument of a lambda before the `IN`';
EXPLAIN plan_document = 1
SELECT arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a, x IN (SELECT x FROM document_ids_only_x) AS found FROM document_ids_only_x;

SELECT '-- an argument of a lambda after the `IN`';
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS found, arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a FROM document_ids_only_x;

DROP TABLE document_ids;
DROP TABLE document_ids_only_x;
