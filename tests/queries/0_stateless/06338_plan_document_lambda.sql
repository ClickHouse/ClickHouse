-- An expression of a plan document can have a lambda. `EXPLAIN plan_document = 1` writes a lambda of a plan as
-- `argument -> body`, with the columns of the node's input in the body under their names.

DROP TABLE IF EXISTS t_doc_arrays;

CREATE TABLE t_doc_arrays (a_id UInt64, a_values Array(UInt64), x UInt64) ENGINE = MergeTree ORDER BY a_id;
INSERT INTO t_doc_arrays VALUES (1, [1, 2, 3], 10), (2, [4, 5], 20), (3, [], 30);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a lambda in a project node and in a filter, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_arrays", "columns": ["a_id", "a_values", "x"], "filter": "arrayExists(v -> v > 1, a_values)"},
  {"id": "p", "op": "project", "input": "r", "columns": ["a_id", "arrayMap(v -> v + x, a_values) AS shifted"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a_id ASC"]}]}$plan$;
SELECT a_id, arrayMap(v -> v + x, a_values) FROM t_doc_arrays WHERE arrayExists(v -> v > 1, a_values) ORDER BY a_id;

SELECT '-- the document of a query: a lambda without a column of the table, with one, and a lambda in a lambda';
EXPLAIN plan_document = 1
SELECT
    arrayMap(v -> toString(v), a_values) AS texts,
    arrayMap(v -> v + x, a_values) AS shifted,
    arrayMap(v -> arraySum(arrayMap(w -> w * v + x, a_values)), a_values) AS sums
FROM t_doc_arrays
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1
FORMAT TSVRaw;

SELECT '-- the body uses the argument `x` and the column `x` of the table: the argument gets another name in the document';
EXPLAIN plan_document = 1
SELECT arrayMap(x -> x + t_doc_arrays.x, a_values) AS shifted FROM t_doc_arrays
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1
FORMAT TSVRaw;
SELECT a_id, arrayMap(x -> x + t_doc_arrays.x, a_values) AS shifted FROM t_doc_arrays ORDER BY a_id;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_arrays", "columns": ["a_id", "a_values", "x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["a_id", "arrayMap(x_2 -> x_2 + x, a_values) AS shifted"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a_id ASC"]}]}$plan$;

DROP TABLE t_doc_arrays;
