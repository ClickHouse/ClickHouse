-- A runtime filter on the key of a lower join can work on both inputs of that join. A plan document can name only one of them.
-- The condition on `amount` keeps the runtime filter in a step above the read, where the printed plan shows it.

DROP TABLE IF EXISTS rf_sales;
DROP TABLE IF EXISTS rf_calendar;
DROP TABLE IF EXISTS rf_promo;
CREATE TABLE rf_sales (day UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_calendar (c_day UInt32) ENGINE = MergeTree ORDER BY c_day SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_promo (p_day UInt32) ENGINE = MergeTree ORDER BY p_day;
INSERT INTO rf_sales SELECT intDiv(number, 100), number FROM numbers(20000);
INSERT INTO rf_calendar SELECT number FROM numbers(10000);
INSERT INTO rf_promo VALUES (10), (20), (30);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, join_algorithm = 'hash';
-- The printed plans depend on these settings.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1;

SELECT '-- `sales`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- `calendar`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- `sales`, `calendar`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales", "calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales", "calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- one input of a `LEFT` join: the join with `promo` removes the rows that the filter does not';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "left", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "filter": "amount > 0"},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "left", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["j_calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- one input of a join in the tasks below an exchange';
SET distributed_plan_execute_locally = 1, distributed_plan_join_runtime_filters = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"], "mode": "parallel"},
  {"id": "x_calendar", "op": "exchange", "kind": "shuffle", "input": "calendar", "keys": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["x_sales", "x_calendar"], "kind": "inner", "on": "day = c_day"},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"], "mode": "parallel"},
  {"id": "x_promo", "op": "exchange", "kind": "shuffle", "input": "promo", "keys": ["p_day"]},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_calendar", "keys": ["day"]},
  {"id": "j_promo", "op": "join", "inputs": ["x_joined", "x_promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "x_result", "op": "exchange", "kind": "gather", "input": "j_promo"},
  {"id": "r", "op": "aggregate", "input": "x_result", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"], "mode": "parallel"},
  {"id": "x_calendar", "op": "exchange", "kind": "shuffle", "input": "calendar", "keys": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["x_sales", "x_calendar"], "kind": "inner", "on": "day = c_day"},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"], "mode": "parallel"},
  {"id": "x_promo", "op": "exchange", "kind": "shuffle", "input": "promo", "keys": ["p_day"]},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_calendar", "keys": ["day"]},
  {"id": "j_promo", "op": "join", "inputs": ["x_joined", "x_promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "x_result", "op": "exchange", "kind": "gather", "input": "j_promo"},
  {"id": "r", "op": "aggregate", "input": "x_result", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

DROP TABLE rf_sales;
DROP TABLE rf_calendar;
DROP TABLE rf_promo;
