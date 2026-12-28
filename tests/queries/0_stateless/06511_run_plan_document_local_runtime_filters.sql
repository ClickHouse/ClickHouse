-- Runtime filters in a plan document for one server. Without the field `runtime_filters_at` the server moves the filter of
-- a join down as far as it can, as for a query in SQL. With the field, the filter works on the rows of the nodes in it.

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
INSERT INTO rf_items SELECT number, number % 10 FROM numbers(200);
INSERT INTO rf_dates SELECT number, intDiv(number, 20) FROM numbers(200);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, enable_join_runtime_filters_index_analysis = 1;
-- The read skips granules by a runtime filter only while it reads. The query in SQL keeps its join order.
SET use_skip_indexes_on_data_read = 1, query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The number of the rows that the read of `rf_sales` takes shows if the filter of `j_dates` skips granules.
SET use_query_condition_cache = 0, merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET join_algorithm = 'hash';

SELECT '-- the server chooses: both filters in the read of `sales`';
-- Without `PREWHERE` a filter in the read is a step of the plan.
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day"},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$
SETTINGS optimize_move_to_prewhere = 0;
SET log_comment = '06511_auto';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day"},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- `j_items`: the filter of `j_dates` between the joins';
-- Without `PREWHERE` a filter in the read is a step of the plan.
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["j_items"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$
SETTINGS optimize_move_to_prewhere = 0;
SET log_comment = '06511_between';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["j_items"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- an empty list: only the filter of `j_dates`';
-- Without `PREWHERE` a filter in the read is a step of the plan.
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id", "runtime_filters_at": []},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$
SETTINGS optimize_move_to_prewhere = 0;
SET log_comment = '06511_one';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id", "runtime_filters_at": []},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- no filters';
-- Without `PREWHERE` a filter in the read is a step of the plan.
EXPLAIN actions = 0, pretty = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id", "runtime_filters_at": []},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": []},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$
SETTINGS optimize_move_to_prewhere = 0;
SET log_comment = '06511_none';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id", "runtime_filters_at": []},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": []},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
SET log_comment = '';

SELECT '-- the query in SQL';
SET log_comment = '06511_sql';
SELECT count(), sum(amount) FROM (SELECT * FROM rf_sales JOIN rf_items ON item = item_id WHERE color = 1) AS s
JOIN rf_dates ON day = date_day WHERE month = 3;
SET log_comment = '';

SELECT '-- rows that the query reads';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, read_rows FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06511_auto', '06511_between', '06511_one', '06511_none', '06511_sql') AND read_rows > 0
ORDER BY read_rows, log_comment;

SELECT '-- a filter on both sides of the first join must be stated at both';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day AND item = date_day", "runtime_filters_at": ["sales", "items"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day AND item = date_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- The filter of `j_dates` works on the rows of `right`, but not on the saved rows, which `counts` reads too.
SELECT '-- a node with two uses keeps the rows for its other use';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "amount"]},
  {"id": "days", "op": "project", "input": "sales", "columns": ["amount % 7 AS other_day"]},
  {"id": "counts", "op": "aggregate", "input": "days", "keys": ["other_day"], "aggregates": ["count() AS other_count"]},
  {"id": "right", "op": "project", "input": "sales", "columns": ["day", "amount"]},
  {"id": "j_days", "op": "join", "inputs": ["counts", "right"], "on": "other_day = day"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "date_day < 3"},
  {"id": "j_dates", "op": "join", "inputs": ["j_days", "dates"], "on": "day = date_day"},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(other_count) AS s"]}]}$plan$;
SELECT count(), sum(other_count)
FROM (SELECT amount % 7 AS other_day, count() AS other_count FROM rf_sales GROUP BY other_day) AS counts
JOIN rf_sales ON other_day = day JOIN rf_dates ON day = date_day WHERE date_day < 3;

SELECT '-- places that are not possible';
-- The second input of the join.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["dates"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The filter stops at the first of two places.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["j_items", "sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No such node.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["no_node"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The join returns the rows without a match.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "kind": "left", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A filter works only with a hash join.
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "algorithm": "full_sorting_merge", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- A new document has no places of filters.
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError NOT_IMPLEMENTED }
SET enable_join_runtime_filters = 0;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "sales", "op": "read", "table": "rf_sales", "columns": ["day", "item", "amount"]},
  {"id": "items", "op": "read", "table": "rf_items", "columns": ["item_id"], "filter": "color = 1"},
  {"id": "dates", "op": "read", "table": "rf_dates", "columns": ["date_day"], "filter": "month = 3"},
  {"id": "j_items", "op": "join", "inputs": ["sales", "items"], "on": "item = item_id"},
  {"id": "j_dates", "op": "join", "inputs": ["j_items", "dates"], "on": "day = date_day", "runtime_filters_at": ["sales"]},
  {"id": "r", "op": "aggregate", "input": "j_dates", "aggregates": ["count() AS c", "sum(amount) AS s"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE rf_sales;
DROP TABLE rf_items;
DROP TABLE rf_dates;
