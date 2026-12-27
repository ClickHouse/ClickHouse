-- The document of a plan names the algorithm of a join when it is not the default. It can change the result: a merge join
-- finds a match for two `NaN` with different bits, and a hash join does not.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_join_swap_table = 0;
SET join_algorithm = DEFAULT;

DROP TABLE IF EXISTS algorithm_left;
DROP TABLE IF EXISTS algorithm_right;
CREATE TABLE algorithm_left (x Float64) ENGINE = Memory;
CREATE TABLE algorithm_right (y Float64) ENGINE = Memory;
INSERT INTO algorithm_left SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)) FROM numbers(2);
INSERT INTO algorithm_right SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)) FROM numbers(2);

SELECT '-- a document with an algorithm, and its document';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the algorithm comes from the setting of the query';
EXPLAIN plan_document = 1 SELECT count() FROM algorithm_left JOIN algorithm_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge,parallel_hash,hash';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge,hash"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the default is not in the document';
EXPLAIN plan_document = 1 SELECT count() FROM algorithm_left JOIN algorithm_right ON x = y;

DROP TABLE algorithm_left;
DROP TABLE algorithm_right;
