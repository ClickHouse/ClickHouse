-- The elements of `[]` have the type `Nothing`. A query cannot return such a column, and a node of a plan document is
-- planned as a query, so the export refuses the plan. An empty array with a type has a document.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

EXPLAIN plan_document = 1 SELECT dummy FROM system.one LEFT ARRAY JOIN [] AS a; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT dummy FROM system.one ARRAY JOIN [] AS a; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT dummy FROM system.one LEFT ARRAY JOIN [] AS a, [1] AS b; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT count(arrayJoin([])) FROM system.one; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS t_empty_array;
CREATE TABLE t_empty_array (a UInt64) ENGINE = MergeTree ORDER BY a;
EXPLAIN plan_document = 1 SELECT a FROM t_empty_array ORDER BY [][a]; -- { serverError NOT_IMPLEMENTED }
DROP TABLE t_empty_array;

SELECT '-- an empty array with a type';
EXPLAIN plan_document = 1 SELECT dummy, a FROM system.one LEFT ARRAY JOIN []::Array(UInt8) AS a;
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["dummy", "[]::Array(UInt8) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true}]}$plan$;

SELECT '-- the elements of an empty map are tuples, which a node can return';
EXPLAIN plan_document = 1 SELECT count() FROM system.one LEFT ARRAY JOIN map() AS a;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["map() AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- NULL and an empty array as values';
EXPLAIN plan_document = 1 SELECT NULL AS x, [] AS y FROM system.one;
