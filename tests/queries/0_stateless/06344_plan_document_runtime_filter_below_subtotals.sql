-- A runtime filter of a plan document drops rows before the join that makes it. Below an aggregation with subtotals
-- the server refuses it: a subtotal is made from the rows of several groups, so it would get another value.

DROP TABLE IF EXISTS t_doc_rf_left;
DROP TABLE IF EXISTS t_doc_rf_right;

CREATE TABLE t_doc_rf_left (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_doc_rf_right (rk UInt64) ENGINE = MergeTree ORDER BY rk;
INSERT INTO t_doc_rf_left VALUES (0, 10), (1, 20);
INSERT INTO t_doc_rf_right VALUES (0);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the query: the subtotal has the rows of the two groups';
SELECT k, total, rk
FROM (SELECT k, sum(v) AS total FROM t_doc_rf_left GROUP BY k WITH ROLLUP) ALL INNER JOIN t_doc_rf_right ON k = rk
ORDER BY total
SETTINGS enable_join_runtime_filters = 0, group_by_use_nulls = 0;

SELECT '-- no subtotals: the filter drops all rows of a group';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_rf_left", "columns": ["k", "v"], "apply_runtime_filters": [{"id": "rf", "key": "k"}]},
  {"id": "a", "op": "aggregate", "input": "l", "keys": ["k"], "aggregates": ["sum(v) AS total"]},
  {"id": "r", "op": "read", "table": "t_doc_rf_right", "columns": ["rk"]},
  {"id": "j", "op": "join", "inputs": ["a", "r"], "kind": "inner", "on": "k = rk", "build_runtime_filters": [{"id": "rf", "key": "rk"}]},
  {"id": "s", "op": "sort", "input": "j", "by": ["total ASC"]}]}$plan$;

SELECT '-- ROLLUP';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_rf_left", "columns": ["k", "v"], "apply_runtime_filters": [{"id": "rf", "key": "k"}]},
  {"id": "a", "op": "aggregate", "input": "l", "keys": ["k"], "aggregates": ["sum(v) AS total"], "grouping": "rollup"},
  {"id": "r", "op": "read", "table": "t_doc_rf_right", "columns": ["rk"]},
  {"id": "j", "op": "join", "inputs": ["a", "r"], "kind": "inner", "on": "k = rk", "build_runtime_filters": [{"id": "rf", "key": "rk"}]},
  {"id": "s", "op": "sort", "input": "j", "by": ["total ASC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- CUBE';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "l", "op": "read", "table": "t_doc_rf_left", "columns": ["k", "v"], "apply_runtime_filters": [{"id": "rf", "key": "k"}]},
  {"id": "a", "op": "aggregate", "input": "l", "keys": ["k"], "aggregates": ["sum(v) AS total"], "grouping": "cube"},
  {"id": "r", "op": "read", "table": "t_doc_rf_right", "columns": ["rk"]},
  {"id": "j", "op": "join", "inputs": ["a", "r"], "kind": "inner", "on": "k = rk", "build_runtime_filters": [{"id": "rf", "key": "rk"}]},
  {"id": "s", "op": "sort", "input": "j", "by": ["total ASC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_rf_left;
DROP TABLE t_doc_rf_right;
