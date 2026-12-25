-- The query uses no element of the arrays, so the plan reads their sizes only, and the document makes arrays of these sizes.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_remove_unused_subcolumns = 1, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS array_sizes;
CREATE TABLE array_sizes (id UInt64, a Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO array_sizes SELECT number, range(number % 5) FROM numbers(100);

SELECT count(), sum(id) FROM array_sizes ARRAY JOIN a;
EXPLAIN plan_document = 1 SELECT count(), sum(id) FROM array_sizes ARRAY JOIN a;

SELECT count(), sum(id) FROM array_sizes LEFT ARRAY JOIN a;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "array_sizes", "columns": ["id", "a.size0"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["id", "arrayWithConstant(`a.size0`, 0) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"], "left": true},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(id) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "array_sizes", "columns": ["id", "a.size0"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["id", "arrayWithConstant(`a.size0`, 0) AS a"]},
  {"id": "j", "op": "array_join", "input": "p", "columns": ["a"]},
  {"id": "g", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(id) AS s"]}]}$plan$;

DROP TABLE array_sizes;
