-- A join node with `"strictness": "asof"` returns, for each row of its input 0, the row of its input 1 that has equal
-- keys and is the closest by the inequality of the `on` expression. The kind of such a join is `inner` or `left`.

DROP TABLE IF EXISTS t_asof_trades;
DROP TABLE IF EXISTS t_asof_quotes;
DROP TABLE IF EXISTS t_asof_symbols;

CREATE TABLE t_asof_trades (t_sym UInt64, t_time UInt64, qty UInt64) ENGINE = MergeTree ORDER BY (t_sym, t_time);
CREATE TABLE t_asof_quotes (q_sym UInt64, q_time UInt64, price UInt64) ENGINE = MergeTree ORDER BY (q_sym, q_time);
CREATE TABLE t_asof_symbols (s_sym UInt64, s_kind UInt64) ENGINE = MergeTree ORDER BY s_sym;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_asof_trades;
SYSTEM STOP MERGES t_asof_quotes;
SYSTEM STOP MERGES t_asof_symbols;
-- The symbols 10 and 11 have no quotes. Each quote has its own time, so a trade has at most one closest quote.
INSERT INTO t_asof_trades SELECT number % 12, number, number % 13 + 1 FROM numbers(3000);
INSERT INTO t_asof_quotes SELECT number % 10, number * 3 + 50, number % 97 FROM numbers(800);
INSERT INTO t_asof_symbols SELECT number, number % 4 FROM numbers(12);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the last quote at or before each trade, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "a", "op": "aggregate", "input": "j",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;
SELECT count(), sum(price * qty), sum(t_time - q_time)
FROM t_asof_trades ASOF JOIN t_asof_quotes ON t_sym = q_sym AND t_time >= q_time;

SELECT '-- a `left` join also returns the trades without a quote: the first quote after each trade, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "left", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time < q_time"},
  {"id": "a", "op": "aggregate", "input": "j",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(q_time) AS times"]}]}$plan$;
SELECT count(), sum(price * qty), sum(q_time)
FROM t_asof_trades ASOF LEFT JOIN t_asof_quotes ON t_sym = q_sym AND t_time < q_time;

SELECT '-- the join makes a runtime filter from the symbols of the quotes, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"],
   "apply_runtime_filters": [{"id": "rf", "key": "t_sym"}]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"], "filter": "q_sym < 3"},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time", "build_runtime_filters": [{"id": "rf", "key": "q_sym"}]},
  {"id": "a", "op": "aggregate", "input": "j",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;
SELECT count(), sum(price * qty), sum(t_time - q_time)
FROM t_asof_trades ASOF JOIN (SELECT * FROM t_asof_quotes WHERE q_sym < 3) AS q ON t_sym = q_sym AND t_time >= q_time;

SELECT '-- the filter of a join above goes through the join to its input 0, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"],
   "apply_runtime_filters": [{"id": "rf", "key": "t_sym"}]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "s", "op": "read", "table": "t_asof_symbols", "columns": ["s_sym"], "filter": "s_kind = 1"},
  {"id": "k", "op": "join", "inputs": ["j", "s"], "kind": "inner", "on": "t_sym = s_sym",
   "build_runtime_filters": [{"id": "rf", "key": "s_sym"}]},
  {"id": "a", "op": "aggregate", "input": "k",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;
SELECT count(), sum(price * qty), sum(t_time - q_time)
FROM t_asof_trades ASOF JOIN t_asof_quotes ON t_sym = q_sym AND t_time >= q_time
    INNER JOIN t_asof_symbols ON t_sym = s_sym
WHERE s_kind = 1;

SELECT '-- without a quote that a filter drops, a trade would get another quote, so a filter cannot go to the input 1';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"],
   "apply_runtime_filters": [{"id": "rf", "key": "q_time"}]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "s", "op": "read", "table": "t_asof_symbols", "columns": ["s_sym"]},
  {"id": "k", "op": "join", "inputs": ["j", "s"], "kind": "inner", "on": "q_time = s_sym",
   "build_runtime_filters": [{"id": "rf", "key": "s_sym"}]},
  {"id": "a", "op": "aggregate", "input": "k", "aggregates": ["count() AS trades"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the document of a query';
EXPLAIN plan_document = 1
SELECT price, qty FROM t_asof_trades ASOF LEFT JOIN t_asof_quotes ON t_sym = q_sym AND t_time >= q_time
SETTINGS enable_join_runtime_filters = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0,
    query_plan_optimize_join_order_limit = 0, query_plan_merge_filters = 1, query_plan_filter_push_down = 1,
    query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- the kind of such a join is `inner` or `left`';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "right", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"}]}$plan$; -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit of the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a plan for a cluster: the two inputs are shuffled by the equal keys';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"], "mode": "parallel"},
  {"id": "st", "op": "exchange", "input": "t", "kind": "shuffle", "keys": ["t_sym"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"], "mode": "parallel"},
  {"id": "sq", "op": "exchange", "input": "q", "kind": "shuffle", "keys": ["q_sym"]},
  {"id": "j", "op": "join", "inputs": ["st", "sq"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;

SELECT '-- a plan for a cluster: each node gets all quotes';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"], "mode": "parallel"},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "bq", "op": "exchange", "input": "q", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["t", "bq"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"], "mode": "parallel"},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "bq", "op": "exchange", "input": "q", "kind": "broadcast"},
  {"id": "j", "op": "join", "inputs": ["t", "bq"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;

SELECT '-- with all trades on each node, each node would return the row of a trade';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "bt", "op": "exchange", "input": "t", "kind": "broadcast"},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"], "mode": "parallel"},
  {"id": "j", "op": "join", "inputs": ["bt", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "g", "op": "exchange", "input": "j", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS trades"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_asof_trades;
DROP TABLE t_asof_quotes;
DROP TABLE t_asof_symbols;
