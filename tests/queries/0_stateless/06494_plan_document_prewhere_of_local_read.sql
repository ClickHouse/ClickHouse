-- The filter of a `read` node becomes `PREWHERE` in a plan for one node, as in a query in SQL.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
SET optimize_move_to_prewhere_if_final = 1, move_all_conditions_to_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SET allow_reorder_prewhere_conditions = 0;

DROP TABLE IF EXISTS t_local_prewhere;
CREATE TABLE t_local_prewhere (a UInt64, b UInt64, c UInt64, s String) ENGINE = ReplacingMergeTree ORDER BY (a, b)
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_local_prewhere;
INSERT INTO t_local_prewhere SELECT number, number % 100, number % 7, toString(number) FROM numbers(1000);
INSERT INTO t_local_prewhere SELECT number, number % 100, number % 5, toString(number) FROM numbers(1000);

SELECT '-- the conditions in the order of the document';
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["s"], "filter": "c = 3 AND b > 90"}]}$plan$;
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["s"], "filter": "b > 90 AND c = 3"}]}$plan$;

SELECT '-- the rows of the document, then of the query';
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["a", "s"], "filter": "c = 3 AND b > 90"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["sum(a) AS total", "sum(length(s)) AS size", "count() AS n"]}]}$plan$;
SELECT sum(a), sum(length(s)), count() FROM t_local_prewhere WHERE c = 3 AND b > 90;

SELECT '-- FINAL: a condition on a column out of the sorting key stays above the read';
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "final": true, "columns": ["s"], "filter": "c = 3 AND b > 90"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "final": true, "columns": ["a", "s"], "filter": "c = 3 AND b > 90"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["sum(a) AS total", "sum(length(s)) AS size", "count() AS n"]}]}$plan$;
SELECT sum(a), sum(length(s)), count() FROM t_local_prewhere FINAL WHERE c = 3 AND b > 90;

DROP TABLE t_local_prewhere;
