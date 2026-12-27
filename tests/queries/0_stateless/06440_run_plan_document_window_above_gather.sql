-- A `gather` exchange with `sorted_by` merges the sorted rows of the tasks, so a window above it needs no other sort.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS window_gather;
CREATE TABLE window_gather (k UInt32, v UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO window_gather SELECT number, number * 7 % 100 FROM numbers(1000);

SELECT '-- the query in SQL';
SELECT count(), sum(rk) FROM (SELECT rank() OVER (ORDER BY v) AS rk FROM window_gather);

SELECT '-- the column of the order has the same name above the sort';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "window_gather", "columns": ["k", "v"]},
  {"id": "e", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["k"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["v ASC"]},
  {"id": "p", "op": "project", "input": "s", "columns": ["k", "v"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p", "sorted_by": ["v ASC"]},
  {"id": "w", "op": "window", "input": "g", "order_by": ["v ASC"], "functions": ["rank() AS rk"]},
  {"id": "a", "op": "aggregate", "input": "w", "aggregates": ["count() AS n", "sum(rk) AS total"]}]}$plan$;

SELECT '-- the column has a new name';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "window_gather", "columns": ["k", "v"]},
  {"id": "e", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["k"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["v ASC"]},
  {"id": "p", "op": "project", "input": "s", "columns": ["v AS o", "k"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p", "sorted_by": ["o ASC"]},
  {"id": "w", "op": "window", "input": "g", "order_by": ["o ASC"], "functions": ["rank() AS rk"]},
  {"id": "a", "op": "aggregate", "input": "w", "aggregates": ["count() AS n", "sum(rk) AS total"]}]}$plan$;

SELECT '-- the exchange does not merge the sorted rows';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "window_gather", "columns": ["k", "v"]},
  {"id": "e", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["k"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["v ASC"]},
  {"id": "p", "op": "project", "input": "s", "columns": ["k", "v"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "w", "op": "window", "input": "g", "order_by": ["v ASC"], "functions": ["rank() AS rk"]},
  {"id": "a", "op": "aggregate", "input": "w", "aggregates": ["count() AS n", "sum(rk) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the rows have another order';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "window_gather", "columns": ["k", "v"]},
  {"id": "e", "op": "exchange", "kind": "scatter", "input": "r", "keys": ["k"]},
  {"id": "s", "op": "sort", "input": "e", "by": ["k ASC"]},
  {"id": "p", "op": "project", "input": "s", "columns": ["k", "v"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p", "sorted_by": ["v ASC"]},
  {"id": "w", "op": "window", "input": "g", "order_by": ["v ASC"], "functions": ["rank() AS rk"]},
  {"id": "a", "op": "aggregate", "input": "w", "aggregates": ["count() AS n", "sum(rk) AS total"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE window_gather;
