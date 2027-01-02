-- In the expressions of a node of a plan document, the id of a set or of a scalar stands for its rows or its value.
-- If something else in the node has the same name, the document is refused: otherwise an expression could get the set or
-- the scalar in the place of what it names.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a scalar and an argument of a lambda';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"],
   "columns": ["arrayMap(__plan_scalar_v -> (__plan_scalar_v AS q), [1, 2]) AS a", "__plan_scalar_v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"],
   "columns": ["arrayMap(x -> arraySum(__plan_scalar_v -> (__plan_scalar_v AS q), [x, 1]), [1, 2]) AS a", "__plan_scalar_v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a scalar and an alias of an expression';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"],
   "columns": ["dummy + 5 AS __plan_scalar_v", "__plan_scalar_v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and an argument of a lambda';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_set_s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "sets": ["__plan_set_s"],
   "columns": ["arrayMap(__plan_set_s -> 2 IN __plan_set_s, [[1], [2]]) AS a", "2 IN __plan_set_s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and an alias of an expression';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_set_s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "sets": ["__plan_set_s"],
   "columns": ["length([1] AS __plan_set_s) AS a", "2 IN __plan_set_s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and a column of the input';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "i", "op": "project", "input": "r", "columns": ["[1] AS __plan_set_s"]},
  {"id": "__plan_set_s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "i", "sets": ["__plan_set_s"], "columns": ["2 IN __plan_set_s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- names that are not the same, and a scalar that keeps its own name';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "__plan_set_s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"], "sets": ["__plan_set_s"],
   "columns": ["arrayMap(x -> x + __plan_scalar_v, [1, 2]) AS a", "arrayMap(x -> x IN __plan_set_s, [1, 2]) AS b", "__plan_scalar_v AS __plan_scalar_v"]}]}$plan$;

-- ------------------------------------------------------------

-- What a name means in a plan document: in a policy or a view, in an id of a set or of a scalar, and in a lambda.

DROP TABLE IF EXISTS names_policy;
DROP VIEW IF EXISTS names_view;
DROP TABLE IF EXISTS names_rows;
CREATE TABLE names_policy (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO names_policy VALUES (1, 0);
CREATE ROW POLICY names_policy_06448 ON names_policy USING (x + 1 AS y) > 0 AND y < 2 TO ALL;
CREATE TABLE names_rows (x UInt64, `a column with space` UInt64, `column.with.dot` UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO names_rows VALUES (1, 10, 100);
CREATE VIEW names_view AS SELECT x + 1 AS x, x AS y FROM names_rows;

SELECT '-- a row policy and a view with an alias that is also a column: SQL, document';
SELECT count() FROM names_policy;
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "names_policy", "columns": ["x", "y"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows"]}]}$plan$;
SELECT x, y FROM names_view;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_view", "columns": ["x", "y"]}]}$plan$;

SELECT '-- in the filter of a read, an alias that is not a column of the table';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x", "y"], "filter": "(x + 1 AS y) > 0 AND y < 5"}]}$plan$;
SELECT '-- an alias with the name of a column of the table is refused, also of a column that the node does not read';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "names_policy", "columns": ["x"], "filter": "(x + 1 AS y) > 0"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "(rand() AS x) % 2 = 0"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- column names with spaces and dots';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["a column with space", "column.with.dot"], "filter": "`a column with space` > 5"},
  {"id": "p", "op": "project", "input": "r", "columns": ["`a column with space` + `column.with.dot` AS total"]}]}$plan$;

SELECT '-- the id of a scalar or of a set must have its prefix and no dot: `s.x` could also be the element `x` of `s`';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "s.x", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["s.x"],
   "columns": ["arrayMap(s -> s.x, [CAST(tuple(1), 'Tuple(x UInt8)')]) AS a", "s.x AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_scalar_s.x", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_s.x"], "columns": ["__plan_scalar_s.x AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "s", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "sets": ["s"], "condition": "x IN (s)"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_set_", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "sets": ["__plan_set_"], "condition": "x IN (__plan_set_)"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_set_1", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "__plan_scalar_v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["__plan_scalar_v"], "sets": ["__plan_set_1"],
   "columns": ["arrayMap(s -> s.x, [CAST(tuple(1), 'Tuple(x UInt8)')]) AS a", "x IN (__plan_set_1) AS b", "__plan_scalar_v AS c"]}]}$plan$;

SELECT '-- a lambda with more than one argument';
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
EXPLAIN plan_document = 1 SELECT arrayMap((a, b) -> arraySum((c, d) -> c * d + a, [b], [b]), [x], [x + 1]) AS result FROM names_rows;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "names_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r",
   "columns": ["arrayMap((a, b) -> arraySum((c, d) -> ((c * d) + a), array(b), array(b)), array(x), array(x + 1)) AS result"]}]}$plan$;
SELECT arrayMap((a, b) -> arraySum((c, d) -> c * d + a, [b], [b]), [x], [x + 1]) AS result FROM names_rows;

DROP ROW POLICY names_policy_06448 ON names_policy;
DROP TABLE names_policy;
DROP VIEW names_view;
DROP TABLE names_rows;

-- ------------------------------------------------------------

-- `additional_result_filter` is SQL of the user, not an expression of the plan document. A name in it means the same as for a query.

DROP TABLE IF EXISTS t_result_filter;
CREATE TABLE t_result_filter (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_result_filter VALUES (1, 0), (0, 5);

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

-- ------------------------------------------------------------

-- While the server plans a node, the inputs of the node are tables with the names `__plan_input_0` and `__plan_input_1`.
-- A column with such a name stays a column.

DROP TABLE IF EXISTS t_name_left;
DROP TABLE IF EXISTS t_name_right;
DROP TABLE IF EXISTS t_name_array;
CREATE TABLE t_name_left (__plan_input_0 UInt64, k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_name_right (y UInt64, __plan_input_1 UInt64) ENGINE = MergeTree ORDER BY y;
CREATE TABLE t_name_array (__plan_input_0 Array(UInt64), k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_name_left VALUES (1, 1), (7, 2);
INSERT INTO t_name_right VALUES (1, 5), (2, 6);
INSERT INTO t_name_array VALUES ([5, 6], 1);

SELECT '-- key of a join';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_name_left", "columns": ["__plan_input_0", "k"]},
  {"id": "b", "op": "read", "table": "t_name_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "on": "__plan_input_0 = y"}]}$plan$;

SELECT '-- another condition of a join, with a column of each input';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_name_left", "columns": ["__plan_input_0", "k"]},
  {"id": "b", "op": "read", "table": "t_name_right", "columns": ["y", "__plan_input_1"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "on": "k = y AND __plan_input_0 > __plan_input_1"}]}$plan$;

SELECT '-- argument of a lambda function in the condition of a join';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_name_left", "columns": ["k"]},
  {"id": "b", "op": "read", "table": "t_name_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "on": "k = y AND arrayExists(__plan_input_0 -> __plan_input_0 = k, [2, 3])"}]}$plan$;

SELECT '-- `ARRAY JOIN`';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_name_array", "columns": ["__plan_input_0", "k"]},
  {"id": "a", "op": "array_join", "input": "r", "columns": ["__plan_input_0"]},
  {"id": "s", "op": "sort", "input": "a", "by": ["__plan_input_0"]}]}$plan$;

SELECT '-- an input table in an expression is an error of the user';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "a", "op": "read", "table": "t_name_left", "columns": ["k"]},
  {"id": "b", "op": "read", "table": "t_name_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["a", "b"], "on": "k = y AND k IN __plan_input_1"}]}$plan$; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_name_left;
DROP TABLE t_name_right;
DROP TABLE t_name_array;
