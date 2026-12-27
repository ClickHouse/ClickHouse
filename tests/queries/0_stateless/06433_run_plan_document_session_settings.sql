-- A plan document states what its nodes do. Settings that change the meaning of the text of a query must not change that.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS left_rows;
DROP TABLE IF EXISTS right_rows;
CREATE TABLE left_rows (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
CREATE TABLE right_rows (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 1, index_granularity_bytes = '10Mi';
INSERT INTO left_rows VALUES (1), (1), (2), (3);
INSERT INTO right_rows VALUES (1), (1), (2);

SELECT '-- The strictness of a join: `all`';
SELECT count() FROM left_rows INNER ALL JOIN right_rows ON x = y;
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "all", "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS join_default_strictness = 'ANY';
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS join_default_strictness = '';

SELECT '-- The strictness of a join: `any`';
SELECT count() FROM left_rows INNER ANY JOIN right_rows ON x = y SETTINGS any_join_distinct_right_table_keys = 0;
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "strictness": "any", "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}' SETTINGS any_join_distinct_right_table_keys = 1;

SELECT '-- `additional_result_filter`: a node below the result changes the column';
SELECT x + 1 AS x FROM left_rows ORDER BY x SETTINGS additional_result_filter = 'x > 2';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["x + 1 AS x"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x"]}]}' SETTINGS additional_result_filter = 'x > 2';

SELECT '-- Only the result has the column';
SELECT sum(x) AS total FROM left_rows SETTINGS additional_result_filter = 'total > 6';
RUN PLAN '{"version": 1, "result": "a", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(x) AS total"]}]}' SETTINGS additional_result_filter = 'total > 6';

SELECT '-- After the limit';
SELECT x FROM left_rows ORDER BY x LIMIT 3 SETTINGS additional_result_filter = 'x > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 3}]}' SETTINGS additional_result_filter = 'x > 1';

SELECT '-- Not in the plan of a set and not in the plan of a scalar';
SELECT x, (SELECT min(x) FROM left_rows) AS lowest FROM left_rows WHERE x IN (SELECT y AS x FROM right_rows) ORDER BY x
SETTINGS additional_result_filter = 'x > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "r", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "rows_of_set", "op": "read", "table": "right_rows", "columns": ["y"]},
  {"id": "__plan_set_x", "op": "project", "input": "rows_of_set", "columns": ["y AS x"]},
  {"id": "rows_of_scalar", "op": "read", "table": "left_rows", "columns": ["x"]},
  {"id": "__plan_scalar_lowest", "op": "aggregate", "input": "rows_of_scalar", "aggregates": ["min(x) AS x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "x IN __plan_set_x", "sets": ["__plan_set_x"]},
  {"id": "p", "op": "project", "input": "f", "columns": ["x", "__plan_scalar_lowest AS lowest"], "scalars": ["__plan_scalar_lowest"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["x"]}]}' SETTINGS additional_result_filter = 'x > 1';

SELECT '-- In a plan with exchanges';
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;
SELECT x, count() AS c FROM left_rows INNER JOIN right_rows ON x = y GROUP BY x ORDER BY x SETTINGS additional_result_filter = 'c > 1';
RUN PLAN '{"version": 1, "result": "s", "nodes": [{"id": "l", "op": "read", "table": "left_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "r", "op": "read", "table": "right_rows", "columns": ["y"], "mode": "parallel"},
  {"id": "xl", "op": "exchange", "kind": "shuffle", "input": "l", "keys": ["x"]},
  {"id": "xr", "op": "exchange", "kind": "shuffle", "input": "r", "keys": ["y"]},
  {"id": "j", "op": "join", "inputs": ["xl", "xr"], "on": "x = y"},
  {"id": "a", "op": "aggregate", "input": "j", "keys": ["x"], "aggregates": ["count() AS c"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "a"},
  {"id": "s", "op": "sort", "input": "g", "by": ["x"]}]}'
SETTINGS additional_result_filter = 'c > 1';

DROP TABLE left_rows;
DROP TABLE right_rows;
