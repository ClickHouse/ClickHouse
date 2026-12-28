-- `additional_result_filter` is SQL of the user, not an expression of the plan document. A name in it means the same as for a query.

DROP TABLE IF EXISTS t_result_filter;
CREATE TABLE t_result_filter (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_result_filter VALUES (1, 0), (0, 5);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- `y` is the alias: the query, then the document';
SET prefer_column_name_to_alias = 0;
SELECT x, y FROM t_result_filter ORDER BY x SETTINGS additional_result_filter = '(x + 1 AS y) > 0 AND y < 2';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_result_filter", "columns": ["x", "y"]}]}$plan$
SETTINGS additional_result_filter = '(x + 1 AS y) > 0 AND y < 2';

SELECT '-- `y` is the column: the query, then the document';
SET prefer_column_name_to_alias = 1;
SELECT x, y FROM t_result_filter ORDER BY x SETTINGS additional_result_filter = '(x + 1 AS y) > 0 AND y < 2';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_result_filter", "columns": ["x", "y"]}]}$plan$
SETTINGS additional_result_filter = '(x + 1 AS y) > 0 AND y < 2';

SELECT '-- a name in an expression of a node is a column of its input, whatever the setting is';
SET prefer_column_name_to_alias = 0;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_result_filter", "columns": ["x", "y"], "filter": "x = 1"},
  {"id": "p", "op": "project", "input": "r", "columns": ["x + 10 AS y", "y + 100 AS z"]}]}$plan$;

DROP TABLE t_result_filter;
