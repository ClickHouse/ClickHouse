-- In the expressions of a node of a plan document, the id of a set or of a scalar stands for its rows or its value.
-- If something else in the node has the same name, the document is refused: otherwise an expression could get the set or
-- the scalar in the place of what it names.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a scalar and an argument of a lambda';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["v"],
   "columns": ["arrayMap(v -> (v AS q), [1, 2]) AS a", "v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["v"],
   "columns": ["arrayMap(x -> arraySum(v -> (v AS q), [x, 1]), [1, 2]) AS a", "v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a scalar and an alias of an expression';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["v"],
   "columns": ["dummy + 5 AS v", "v AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and an argument of a lambda';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "sets": ["s"],
   "columns": ["arrayMap(s -> 2 IN s, [[1], [2]]) AS a", "2 IN s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and an alias of an expression';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "sets": ["s"],
   "columns": ["length([1] AS s) AS a", "2 IN s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a set and a column of the input';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "i", "op": "project", "input": "r", "columns": ["[1] AS s"]},
  {"id": "s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "i", "sets": ["s"], "columns": ["2 IN s AS b"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- names that are not the same, and a scalar that keeps its own name';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "rs", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "v", "op": "project", "input": "r", "columns": ["100 AS value"]},
  {"id": "s", "op": "project", "input": "rs", "columns": ["2 AS value"]},
  {"id": "p", "op": "project", "input": "r", "scalars": ["v"], "sets": ["s"],
   "columns": ["arrayMap(x -> x + v, [1, 2]) AS a", "arrayMap(x -> x IN s, [1, 2]) AS b", "v AS v"]}]}$plan$;
