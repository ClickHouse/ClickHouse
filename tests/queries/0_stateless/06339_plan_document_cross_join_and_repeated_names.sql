-- Three forms of a plan document: a join of the kind `cross`, a node that returns no columns, and a result with one
-- column name two times.

DROP TABLE IF EXISTS t_doc_sizes;
DROP TABLE IF EXISTS t_doc_colors;

CREATE TABLE t_doc_sizes (s_id UInt64, s_name String) ENGINE = MergeTree ORDER BY s_id;
CREATE TABLE t_doc_colors (c_id UInt64, c_name String) ENGINE = MergeTree ORDER BY c_id;
INSERT INTO t_doc_sizes VALUES (1, 'small'), (2, 'large');
INSERT INTO t_doc_colors VALUES (1, 'red'), (2, 'green'), (3, 'blue');

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a cross join has no condition';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "a", "op": "read", "table": "t_doc_sizes", "columns": ["s_name"]},
  {"id": "b", "op": "read", "table": "t_doc_colors", "columns": ["c_name"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "kind": "cross"},
  {"id": "s", "op": "sort", "input": "j", "by": ["s_name ASC", "c_name ASC"]}]}$plan$;

SELECT '-- the document of a query with a cross join';
EXPLAIN plan_document = 1 SELECT s_name, c_name FROM t_doc_sizes, t_doc_colors
SETTINGS query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_merge_expressions = 1,
    query_plan_remove_unused_columns = 1, enable_join_runtime_filters = 0;

SELECT '-- a cross join with a condition is not correct';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_doc_sizes", "columns": ["s_id"]},
  {"id": "b", "op": "read", "table": "t_doc_colors", "columns": ["c_id"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "kind": "cross", "on": "s_id = c_id"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a read node without columns gives only the number of the rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_colors", "columns": [], "filter": "c_id > 1"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS colors"]}]}$plan$;

SELECT '-- the document of a query that reads no column';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_colors
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- one aggregate two times in the result: the document computes it one time';
EXPLAIN plan_document = 1 SELECT min(c_id), min(c_id), max(c_id) AS largest FROM t_doc_colors
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SELECT min(c_id), min(c_id), max(c_id) AS largest FROM t_doc_colors;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_colors", "columns": ["c_id"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["min(c_id) AS smallest", "max(c_id) AS largest"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["smallest AS `min(c_id)`", "smallest AS `min(c_id)`", "largest"]}]}$plan$
FORMAT TSVWithNames;

DROP TABLE t_doc_sizes;
DROP TABLE t_doc_colors;
