-- An expression of a document names the set of an `IN` by the id of a node. The exporter must not give a node an id that
-- is also the name of a column, of a result or of an argument of a lambda: the server refuses such a document.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

DROP TABLE IF EXISTS document_ids;
CREATE TABLE document_ids (x UInt64, read_2 UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids VALUES (1, 1), (2, 1);
DROP TABLE IF EXISTS document_ids_only_x;
CREATE TABLE document_ids_only_x (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO document_ids_only_x VALUES (1);

SELECT '-- a column of the input';
SELECT read_2, read_2 IN (SELECT x FROM document_ids) AS found FROM document_ids;
EXPLAIN plan_document = 1
SELECT read_2, read_2 IN (SELECT x FROM document_ids) AS found FROM document_ids;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids", "columns": ["read_2"]},
  {"id": "read_3", "op": "read", "table": "document_ids", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["read_2", "read_2 IN (read_3) AS found"], "sets": ["read_3"]}]}$plan$;

SELECT '-- a column of the table that the query does not read';
SELECT x FROM document_ids WHERE x IN (SELECT x FROM document_ids_only_x) ORDER BY x;
EXPLAIN plan_document = 1
SELECT x FROM document_ids WHERE x IN (SELECT x FROM document_ids_only_x) ORDER BY x;
RUN PLAN $plan${"version": 1, "result": "sort_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids", "columns": ["x"], "filter": "x IN (read_3)", "sets": ["read_3"]},
  {"id": "read_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "sort_3", "op": "sort", "input": "read_1", "by": ["x ASC"]}]}$plan$;

SELECT '-- a column of the result';
SELECT x IN (SELECT x FROM document_ids_only_x) AS read_2 FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS read_2 FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "read_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["x IN (read_3) AS read_2"], "sets": ["read_3"]}]}$plan$;

SELECT '-- an argument of a lambda before the `IN`';
SELECT arrayMap(read_2 -> read_2 + 1, [x]) AS a, x IN (SELECT x FROM document_ids_only_x) AS found FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT arrayMap(read_2 -> read_2 + 1, [x]) AS a, x IN (SELECT x FROM document_ids_only_x) AS found FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "read_3", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["arrayMap(read_2 -> (read_2 + 1), array(x)) AS a", "x IN (read_3) AS found"], "sets": ["read_3"]}]}$plan$;

SELECT '-- an argument of a lambda after the `IN`';
SELECT x IN (SELECT x FROM document_ids_only_x) AS found, arrayMap(read_2 -> read_2 + 1, [x]) AS a FROM document_ids_only_x;
EXPLAIN plan_document = 1
SELECT x IN (SELECT x FROM document_ids_only_x) AS found, arrayMap(read_2 -> read_2 + 1, [x]) AS a FROM document_ids_only_x;
RUN PLAN $plan${"version": 1, "result": "project_3", "nodes": [
  {"id": "read_1", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "read_2", "op": "read", "table": "document_ids_only_x", "columns": ["x"]},
  {"id": "project_3", "op": "project", "input": "read_1", "columns": ["x IN (read_2) AS found", "arrayMap(read_2_2 -> (read_2_2 + 1), array(x)) AS a"], "sets": ["read_2"]}]}$plan$;

DROP TABLE document_ids;
DROP TABLE document_ids_only_x;
