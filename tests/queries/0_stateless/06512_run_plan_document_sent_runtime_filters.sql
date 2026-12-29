-- In a plan document with exchanges, `runtime_filters_at` names a `read` or an `exchange` node below an exchange. The server
-- then always sends the filter to the tasks of that node. Without the field it sends the filter only when the row estimates
-- say that it is useful.

DROP TABLE IF EXISTS rf_sales;
DROP TABLE IF EXISTS rf_dates;

CREATE TABLE rf_sales (day UInt32, item UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_dates (date_day UInt32) ENGINE = MergeTree ORDER BY date_day
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES rf_sales;
SYSTEM STOP MERGES rf_dates;
INSERT INTO rf_sales SELECT intDiv(number, 100), number * 7 % 200, number FROM numbers(20000);
-- This table has more rows than `rf_sales`, so the row estimates say that its filter is not useful.
INSERT INTO rf_dates SELECT number FROM numbers(30000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;
SET enable_join_runtime_filters = 1, distributed_plan_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Without `PREWHERE` a runtime filter stays in a step above the read, where the printed plan shows it.
SET optimize_move_to_prewhere = 0;

SELECT '-- no filter is sent';
SET log_comment = '06512_none';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "x_items", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$
SETTINGS distributed_plan_join_runtime_filters = 0;
SET log_comment = '';

SELECT '-- in the read of `sales`';
SET log_comment = '06512_read';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "x_items", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- above the first exchange of `sales`';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "x_items", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_items"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '06512_exchange';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"], "mode": "parallel"},
  {"id": "x_items", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["item"]},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "x_items", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_items"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- a filter that is sent has its own task: the number of tasks more than without a filter';
SYSTEM FLUSH LOGS query_log;
SELECT countIf(log_comment = '06512_read') - countIf(log_comment = '06512_none') AS in_the_read,
    countIf(log_comment = '06512_exchange') - countIf(log_comment = '06512_none') AS above_the_exchange
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06512_none', '06512_read', '06512_exchange');

SELECT '-- places that are not possible';
-- `x_days` is in the task of the join.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day"], "mode": "parallel"},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["x_days"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The server that runs the task of `large` can move the filter below it.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "large", "op": "filter", "input": "sales", "condition": "amount > 100"},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "large", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["large"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The task of the join adds a filter on its own.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day"], "mode": "parallel"},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": []},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The filter of an anti join cannot be sent.
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day"], "mode": "parallel"},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "kind": "left", "strictness": "anti",
   "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$; -- { serverError NOT_IMPLEMENTED }
-- The setting turns the sending of filters off.
SET distributed_plan_join_runtime_filters = 0;
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day"], "mode": "parallel"},
  {"id": "x_days", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["date_day"]},
  {"id": "j", "op": "join", "inputs": ["x_days", "x_dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE rf_sales;
DROP TABLE rf_dates;
