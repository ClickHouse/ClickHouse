-- A filter of a plan can compute a value, test it and return it. The document gives the value a name in the condition,
-- so it is computed one time: the returned value is the one that the filter tested.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, make_distributed_plan = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1, query_plan_filter_push_down = 1;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS filter_rows;
CREATE TABLE filter_rows (x UInt64, v UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 100;
INSERT INTO filter_rows SELECT number, number % 7 FROM numbers(1000);

SELECT '-- a random value and a hash in the filter of a read';
EXPLAIN plan_document = 1 SELECT x, r FROM (SELECT x, rand() AS r FROM filter_rows) WHERE r % 2 = 0 AND x < 100;
EXPLAIN plan_document = 1 SELECT x, h FROM (SELECT x, sipHash64(v) AS h FROM filter_rows) WHERE h % 2 = 0;
SELECT '-- two values, in the order of the condition';
EXPLAIN plan_document = 1 SELECT x, s, h FROM (SELECT x, sipHash64(v) AS h, x + v AS s FROM filter_rows) WHERE h % 2 = 0 AND s % 3 = 0;
SELECT '-- the whole condition is returned';
EXPLAIN plan_document = 1 SELECT x, c FROM (SELECT x, x % 2 = 1 AS c FROM filter_rows) WHERE c;
SELECT '-- a filter above an aggregation, with a value of `grouping`';
EXPLAIN plan_document = 1
SELECT k, g, d FROM (SELECT v AS k, grouping(k) AS g, sum(x) + rand() AS d FROM filter_rows GROUP BY ROLLUP(k)) WHERE d % 2 = 0 AND g = 0;

SELECT '-- the returned values pass the condition, and the read uses the primary key: rows with a wrong value, rows with a wrong key';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "filter_rows", "columns": ["x", "r"], "filter": "(rand() AS r) % 2 = 0 AND x < 100"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["countIf(r % 2 = 1) AS wrong_values", "countIf(x >= 100) AS wrong_keys"]}]}$plan$
SETTINGS force_primary_key = 1;
SELECT '-- the same in a filter node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "filter_rows", "columns": ["x"]},
  {"id": "f", "op": "filter", "input": "r", "condition": "(rand() AS r) % 2 = 0", "columns": ["x", "r"]},
  {"id": "a", "op": "aggregate", "input": "f", "aggregates": ["countIf(r % 2 = 1) AS wrong_values"]}]}$plan$;

DROP TABLE filter_rows;
