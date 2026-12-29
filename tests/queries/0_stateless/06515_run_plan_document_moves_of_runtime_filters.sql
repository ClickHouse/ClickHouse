-- How far the server moves the runtime filter of a join in a plan document, and when a stated algorithm keeps the filter.

DROP TABLE IF EXISTS rf_sales;
DROP TABLE IF EXISTS rf_dates;
DROP TABLE IF EXISTS rf_calendar;
CREATE TABLE rf_sales (day UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day
SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_dates (d UInt32) ENGINE = MergeTree ORDER BY d;
CREATE TABLE rf_calendar (c_day UInt32) ENGINE = MergeTree ORDER BY c_day;
SYSTEM STOP MERGES rf_sales;
INSERT INTO rf_sales SELECT intDiv(number, 100), number FROM numbers(20000);
INSERT INTO rf_dates SELECT number * 3 FROM numbers(3);
INSERT INTO rf_calendar SELECT number FROM numbers(200);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- The number of the rows that the read of `rf_sales` takes shows if the filter skips granules.
SET use_skip_indexes_on_data_read = 1, enable_join_runtime_filters_index_analysis = 1, use_query_condition_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- The printed plan depends on these settings.
-- Without `PREWHERE` a runtime filter stays in a step above the read, where the printed plan shows it.
SET optimize_move_to_prewhere = 0, query_plan_remove_unused_columns = 1;

SELECT '-- below a `filter` node and an aggregation';
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "hash"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;

SELECT '-- the same rows in all cases';
SET log_comment = '06515_filter';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "hash"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '06515_place';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "hash", "runtime_filters_at": ["large"]},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '06515_block';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100 AND blockSize() > 0"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "hash"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '06515_list_direct_hash';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "direct,hash,inequality"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '06515_list_hash_merge';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "hash,full_sorting_merge"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '06515_list_merge_hash';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "totals", "op": "aggregate", "input": "sales", "keys": ["day"], "aggregates": ["sum(amount) AS total"]},
  {"id": "large", "op": "filter", "input": "totals", "condition": "total > 100"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"]},
  {"id": "j", "op": "join", "inputs": ["large", "dates"], "on": "day = d", "algorithm": "full_sorting_merge,hash"},
  {"id": "r", "op": "aggregate", "input": "j", "aggregates": ["count() AS c", "sum(total) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- all rows are read when the filter stays at the stated place, when the condition below it depends on the rows';
SELECT '-- that come to it, and when the first algorithm of the list is not a hash join';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows < 2000 ? 'some rows' : 'all rows' FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06515_filter', '06515_place', '06515_block', '06515_list_direct_hash', '06515_list_hash_merge', '06515_list_merge_hash') AND read_rows > 0
ORDER BY log_comment;

SELECT '-- the filter also goes to `calendar`, which is in the task of the join: only `sales` is stated';
SET distributed_plan_execute_locally = 1, distributed_plan_join_runtime_filters = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"], "mode": "replicated"},
  {"id": "j_calendar", "op": "join", "inputs": ["x_sales", "calendar"], "on": "day = c_day"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["d"]},
  {"id": "j_dates", "op": "join", "inputs": ["j_calendar", "x_dates"], "on": "day = d", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"], "mode": "replicated"},
  {"id": "j_calendar", "op": "join", "inputs": ["x_sales", "calendar"], "on": "day = c_day"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["d"]},
  {"id": "j_dates", "op": "join", "inputs": ["j_calendar", "x_dates"], "on": "day = d", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- a persisted exchange cannot send the filter';
SET distributed_plan_force_exchange_kind = 'Persisted';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"], "mode": "parallel"},
  {"id": "x_sales", "op": "exchange", "kind": "shuffle", "input": "sales", "keys": ["day"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"], "mode": "replicated"},
  {"id": "j_calendar", "op": "join", "inputs": ["x_sales", "calendar"], "on": "day = c_day"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["d"], "mode": "parallel"},
  {"id": "x_dates", "op": "exchange", "kind": "shuffle", "input": "dates", "keys": ["d"]},
  {"id": "j_dates", "op": "join", "inputs": ["j_calendar", "x_dates"], "on": "day = d", "runtime_filters_at": ["sales"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j_dates"},
  {"id": "r", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }

DROP TABLE rf_sales;
DROP TABLE rf_dates;
DROP TABLE rf_calendar;

-- ------------------------------------------------------------

-- A runtime filter on the key of a lower join can work on both inputs of that join. A plan document can name only one of them.

SET distributed_plan_force_exchange_kind = DEFAULT;

DROP TABLE IF EXISTS rf_sales;
DROP TABLE IF EXISTS rf_calendar;
DROP TABLE IF EXISTS rf_promo;
CREATE TABLE rf_sales (day UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_calendar (c_day UInt32) ENGINE = MergeTree ORDER BY c_day SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi';
CREATE TABLE rf_promo (p_day UInt32) ENGINE = MergeTree ORDER BY p_day;
INSERT INTO rf_sales SELECT intDiv(number, 100), number FROM numbers(20000);
INSERT INTO rf_calendar SELECT number FROM numbers(10000);
INSERT INTO rf_promo VALUES (10), (20), (30);

SET join_algorithm = 'hash';
-- The printed plans depend on these settings.
-- Without `PREWHERE` a runtime filter stays in a step above the read, where the printed plan shows it.

SELECT '-- `sales`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- `calendar`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- `sales`, `calendar`';
EXPLAIN actions = 0, pretty = 1, compact = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales", "calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "inner", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales", "calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- one input of a `LEFT` join: the join with `promo` removes the rows that the filter does not';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "left", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "calendar", "op": "read", "table": "rf_calendar", "columns": ["c_day"]},
  {"id": "j_calendar", "op": "join", "inputs": ["sales", "calendar"], "kind": "left", "on": "day = c_day", "runtime_filters_at": []},
  {"id": "promo", "op": "read", "table": "rf_promo", "columns": ["p_day"]},
  {"id": "j_promo", "op": "join", "inputs": ["j_calendar", "promo"], "on": "day = p_day", "runtime_filters_at": ["j_calendar"]},
  {"id": "r", "op": "aggregate", "input": "j_promo", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;

SELECT '-- one input of a join in the tasks below an exchange';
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
