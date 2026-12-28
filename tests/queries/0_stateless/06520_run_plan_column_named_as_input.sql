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

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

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
