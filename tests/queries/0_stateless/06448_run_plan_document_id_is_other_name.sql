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
