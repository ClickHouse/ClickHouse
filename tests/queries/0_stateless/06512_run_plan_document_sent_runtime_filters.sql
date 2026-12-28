-- In a plan document with exchanges, `runtime_filters_at` names a `read` or an `exchange` node below an exchange. The server
-- then always sends the filter to the tasks of that node. Without the field it sends the filter only when the row estimates
-- say that it is useful.

DROP TABLE IF EXISTS rf_sales;
DROP TABLE IF EXISTS rf_items;
DROP TABLE IF EXISTS rf_dates;

CREATE TABLE rf_sales (day UInt32, item UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_items (item_id UInt32, color UInt32) ENGINE = MergeTree ORDER BY item_id
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_dates (date_day UInt32, month UInt32) ENGINE = MergeTree ORDER BY date_day
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES rf_sales;
SYSTEM STOP MERGES rf_items;
SYSTEM STOP MERGES rf_dates;
INSERT INTO rf_sales SELECT intDiv(number, 100), number * 7 % 200, number FROM numbers(20000);
-- These tables have more rows than `rf_sales`, so the server does not send a filter from them on its own.
INSERT INTO rf_items SELECT number, number % 10 FROM numbers(30000);
INSERT INTO rf_dates SELECT number, intDiv(number, 20) FROM numbers(30000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;
SET enable_join_runtime_filters = 1, distributed_plan_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Without `PREWHERE` a runtime filter stays in a step above the read, where the printed plan shows it.
SET optimize_move_to_prewhere = 0;

SELECT '-- the server chooses';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '06512_auto';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- in the read of `sales`';
SET log_comment = '06512_read';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- above the exchange of `sales`';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '06512_exchange';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- a filter that is sent has its own tasks';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count() FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06512_auto', '06512_read', '06512_exchange')
GROUP BY log_comment ORDER BY log_comment;

SELECT '-- places that are not possible';
-- The task of the join.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_joined"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The server that runs the task can move the filter below the join.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["j_items"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The task adds a filter on its own.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": []},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The filter of this join cannot be sent.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "kind": "left", "strictness": "anti", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
SET distributed_plan_join_runtime_filters = 0;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "mode": "parallel"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "items", "keys": ["item_id"]},
  {"id": "j_items", "op": "join", "inputs": ["x_sales", "x_items"], "on": "item = item_id"},
  {"id": "x_joined", "op": "exchange", "kind": "shuffle", "input": "j_items", "keys": ["day"]},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j_dates", "op": "join", "inputs": ["x_joined", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE rf_sales;
DROP TABLE rf_items;
DROP TABLE rf_dates;
