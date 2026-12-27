-- An expression of a document names the set of an `IN` by the id of a node. The exporter must not give a node an id that
-- is also the name of a column, of a result or of an argument of a lambda: the server refuses such a document.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

DROP TABLE IF EXISTS document_ids;
CREATE TABLE document_ids (x UInt64, __plan_set_2 UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids VALUES (1, 1), (2, 1);
DROP TABLE IF EXISTS document_ids_only_x;
CREATE TABLE document_ids_only_x (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids_only_x VALUES (1);

SELECT '-- a column of the input';
SELECT __plan_set_2, __plan_set_2 IN (SELECT x FROM document_ids) AS found FROM document_ids;
EXPLAIN plan_document = 1
SELECT __plan_set_2, __plan_set_2 IN (SELECT x FROM document_ids) AS found FROM document_ids;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids", "columns": ["__plan_set_2"]},
  {"id": "__plan_set_3", "op": "read", "table": "document_ids", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["__plan_set_2", "__plan_set_2 IN (__plan_set_3) AS found"], "sets": ["__plan_set_3"]}]}$plan$;

SELECT '-- a column of the table that the query does not read';
SELECT x FROM document_ids WHERE x IN (SELECT x FROM document_ids_only_x) ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM document_ids WHERE x IN (SELECT x FROM document_ids_only_x) ORDER BY x;
RUN PLAN $plan${"version": 1, "result": "sort_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids", "columns": ["x"], "filter": "x IN (__plan_set_3)", "sets": ["__plan_set_3"]},
  {"id": "__plan_set_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "sort_3", "op": "sort", "input": "read_1", "by": ["x ASC"]}]}$plan$;

SELECT '-- a column of the result';
SELECT x IN (SELECT x FROM document_ids_only_x) AS __plan_set_2 FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS __plan_set_2 FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "__plan_set_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["x IN (__plan_set_3) AS __plan_set_2"], "sets": ["__plan_set_3"]}]}$plan$;

SELECT '-- an argument of a lambda before the `IN`';
SELECT arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a, x IN (SELECT x FROM document_ids_only_x) AS found FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a, x IN (SELECT x FROM document_ids_only_x) AS found FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "__plan_set_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["arrayMap(__plan_set_2 -> (__plan_set_2 + 1), array(x)) AS a", "x IN (__plan_set_3) AS found"], "sets": ["__plan_set_3"]}]}$plan$;

SELECT '-- an argument of a lambda after the `IN`';
SELECT x IN (SELECT x FROM document_ids_only_x) AS found, arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS found, arrayMap(__plan_set_2 -> __plan_set_2 + 1, [x]) AS a FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "__plan_set_2", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["x IN (__plan_set_2) AS found", "arrayMap(__plan_set_2_2 -> (__plan_set_2_2 + 1), array(x)) AS a"], "sets": ["__plan_set_2"]}]}$plan$;

DROP TABLE document_ids;
DROP TABLE document_ids_only_x;
