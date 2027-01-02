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

SELECT '-- the quotes have only some of the symbols, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"], "filter": "q_sym < 3"},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof", "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "a", "op": "aggregate", "input": "j",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;
SELECT count(), sum(price * qty), sum(t_time - q_time)
FROM t_asof_trades ASOF JOIN (SELECT * FROM t_asof_quotes WHERE q_sym < 3) AS q ON t_sym = q_sym AND t_time >= q_time;

SELECT '-- a join above the `asof` join, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "t", "op": "read", "table": "t_asof_trades", "columns": ["t_sym", "t_time", "qty"]},
  {"id": "q", "op": "read", "table": "t_asof_quotes", "columns": ["q_sym", "q_time", "price"]},
  {"id": "j", "op": "join", "inputs": ["t", "q"], "kind": "inner", "strictness": "asof",
   "on": "t_sym = q_sym AND t_time >= q_time"},
  {"id": "s", "op": "read", "table": "t_asof_symbols", "columns": ["s_sym"], "filter": "s_kind = 1"},
  {"id": "k", "op": "join", "inputs": ["j", "s"], "kind": "inner", "on": "t_sym = s_sym"},
  {"id": "a", "op": "aggregate", "input": "k",
   "aggregates": ["count() AS trades", "sum(price * qty) AS total", "sum(t_time - q_time) AS age"]}]}$plan$;
SELECT count(), sum(price * qty), sum(t_time - q_time)
FROM t_asof_trades ASOF JOIN t_asof_quotes ON t_sym = q_sym AND t_time >= q_time
    INNER JOIN t_asof_symbols ON t_sym = s_sym
WHERE s_kind = 1;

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

DROP TABLE t_asof_trades;
DROP TABLE t_asof_quotes;
DROP TABLE t_asof_symbols;

-- ------------------------------------------------------------

-- The document of a plan names the algorithm of a join when it is not the default. It can change the result: a merge join
-- finds a match for two `NaN` with different bits, and a hash join does not.

SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_join_swap_table = 0;
SET join_algorithm = DEFAULT;

DROP TABLE IF EXISTS algorithm_left;
DROP TABLE IF EXISTS algorithm_right;
CREATE TABLE algorithm_left (x Float64) ENGINE = Memory;
CREATE TABLE algorithm_right (y Float64) ENGINE = Memory;
INSERT INTO algorithm_left SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)) FROM numbers(2);
INSERT INTO algorithm_right SELECT reinterpretAsFloat64(toUInt64(0x7ff8000000000000 + number)) FROM numbers(2);

SELECT '-- a document with an algorithm, and its document';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the algorithm comes from the setting of the query';
EXPLAIN plan_document = 1 SELECT count() FROM algorithm_left JOIN algorithm_right ON x = y SETTINGS join_algorithm = 'full_sorting_merge,parallel_hash,hash';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "algorithm_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "algorithm_right", "columns": ["y"]},
  {"id": "j", "op": "join", "inputs": ["l", "r"], "on": "x = y", "algorithm": "full_sorting_merge,hash"},
  {"id": "a", "op": "aggregate", "input": "j", "aggregates": ["count() AS c"]}]}$plan$;

SELECT '-- the default is not in the document';
EXPLAIN plan_document = 1 SELECT count() FROM algorithm_left JOIN algorithm_right ON x = y;

DROP TABLE algorithm_left;
DROP TABLE algorithm_right;

-- ------------------------------------------------------------

-- A join computes some of its result columns before it looks for matches: a cast of a `USING` key and `toNullable` for
-- `join_use_nulls`. A row without a match then has `NULL` in such a column. A document computes these values in a `project`
-- node below the join, so that they are `NULL` too, and not the default value of the column of the table.

SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_narrow;
DROP TABLE IF EXISTS t_nullable;
CREATE TABLE t_narrow (k UInt8, s String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_nullable (k Nullable(UInt64), t String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_narrow VALUES (3, 'a'), (5, 'b');
INSERT INTO t_nullable VALUES (3, 'x'), (4, 'y');

SELECT '-- a `FULL` join: both inputs can have rows without a match, and one key has a cast';
SET join_use_nulls = 0;
EXPLAIN plan_document = 1 SELECT t_narrow.k AS a, s, t_nullable.k AS b, t FROM t_narrow FULL JOIN t_nullable USING (k) ORDER BY ALL;
SELECT t_narrow.k AS a, s, t_nullable.k AS b, t FROM t_narrow FULL JOIN t_nullable USING (k) ORDER BY ALL;
-- The document does not depend on the setting.
SET join_use_nulls = 1;
RUN PLAN $plan${"version": 1, "result": "project_8", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_narrow", "columns": ["k", "s"]},
  {"id": "read_2", "op": "read", "table": "t_nullable", "columns": ["k", "t"]},
  {"id": "project_3", "op": "project", "input": "read_2", "columns": ["k AS k_2", "t"]},
  {"id": "project_4", "op": "project", "input": "read_1", "columns": ["k", "s", "_CAST(k, 'Nullable(UInt64)') AS _CAST_1"]},
  {"id": "join_5", "op": "join", "inputs": ["project_4", "project_3"], "kind": "full", "on": "k = k_2"},
  {"id": "project_6", "op": "project", "input": "join_5", "columns": ["_CAST_1 AS k", "s", "k_2", "t"]},
  {"id": "sort_7", "op": "sort", "input": "project_6", "by": ["k ASC", "s ASC", "k_2 ASC", "t ASC"]},
  {"id": "project_8", "op": "project", "input": "sort_7", "columns": ["k AS a", "s", "k_2 AS b", "t"]}]}$plan$;

SELECT '-- a `RIGHT` join: only the cast of the left key goes below the join';
SET join_use_nulls = 0;
EXPLAIN plan_document = 1 SELECT t_narrow.k AS a, t_nullable.k AS b FROM t_narrow RIGHT JOIN t_nullable USING (k) ORDER BY ALL;
SELECT t_narrow.k AS a, t_nullable.k AS b FROM t_narrow RIGHT JOIN t_nullable USING (k) ORDER BY ALL;
-- The document does not depend on the setting.
SET join_use_nulls = 1;
RUN PLAN $plan${"version": 1, "result": "project_8", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_narrow", "columns": ["k"]},
  {"id": "read_2", "op": "read", "table": "t_nullable", "columns": ["k"]},
  {"id": "project_3", "op": "project", "input": "read_2", "columns": ["k AS k_2"]},
  {"id": "project_4", "op": "project", "input": "read_1", "columns": ["k", "_CAST(k, 'Nullable(UInt64)') AS _CAST_1"]},
  {"id": "join_5", "op": "join", "inputs": ["project_4", "project_3"], "kind": "right", "on": "k = k_2"},
  {"id": "project_6", "op": "project", "input": "join_5", "columns": ["_CAST_1 AS k", "k_2"]},
  {"id": "sort_7", "op": "sort", "input": "project_6", "by": ["k ASC", "k_2 ASC"]},
  {"id": "project_8", "op": "project", "input": "sort_7", "columns": ["k AS a", "k_2 AS b"]}]}$plan$;

SELECT '-- a `LEFT` join: the cast of the left key can stay above the join';
SET join_use_nulls = 0;
EXPLAIN plan_document = 1 SELECT t_narrow.k AS a, t_nullable.k AS b FROM t_narrow LEFT JOIN t_nullable USING (k) ORDER BY ALL;
SELECT t_narrow.k AS a, t_nullable.k AS b FROM t_narrow LEFT JOIN t_nullable USING (k) ORDER BY ALL;
-- The document does not depend on the setting.
SET join_use_nulls = 1;
RUN PLAN $plan${"version": 1, "result": "project_7", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_narrow", "columns": ["k"]},
  {"id": "read_2", "op": "read", "table": "t_nullable", "columns": ["k"]},
  {"id": "project_3", "op": "project", "input": "read_2", "columns": ["k AS k_2"]},
  {"id": "join_4", "op": "join", "inputs": ["read_1", "project_3"], "kind": "left", "on": "k = k_2"},
  {"id": "project_5", "op": "project", "input": "join_4", "columns": ["_CAST(k, 'Nullable(UInt64)') AS k", "k_2"]},
  {"id": "sort_6", "op": "sort", "input": "project_5", "by": ["k ASC", "k_2 ASC"]},
  {"id": "project_7", "op": "project", "input": "sort_6", "columns": ["k AS a", "k_2 AS b"]}]}$plan$;

SELECT '-- `join_use_nulls`, and a condition after the join on such a value';
EXPLAIN plan_document = 1 SELECT t_nullable.k AS a, t_narrow.k AS b, s FROM t_nullable LEFT JOIN t_narrow ON t_nullable.k = t_narrow.k WHERE isNull(t_narrow.k) OR t_nullable.k > 0 ORDER BY ALL;
SELECT t_nullable.k AS a, t_narrow.k AS b, s FROM t_nullable LEFT JOIN t_narrow ON t_nullable.k = t_narrow.k WHERE isNull(t_narrow.k) OR t_nullable.k > 0 ORDER BY ALL;
-- The document does not depend on the setting.
SET join_use_nulls = 0;
RUN PLAN $plan${"version": 1, "result": "project_9", "nodes": [
  {"id": "read_1", "op": "read", "table": "t_nullable", "columns": ["k"]},
  {"id": "read_2", "op": "read", "table": "t_narrow", "columns": ["k", "s"]},
  {"id": "project_3", "op": "project", "input": "read_2", "columns": ["k AS k_2", "s"]},
  {"id": "project_4", "op": "project", "input": "project_3", "columns": ["k_2", "s", "toNullable(k_2) AS toNullable_1", "toNullable(s) AS toNullable_2"]},
  {"id": "join_5", "op": "join", "inputs": ["read_1", "project_4"], "kind": "left", "on": "k = k_2"},
  {"id": "project_6", "op": "project", "input": "join_5", "columns": ["k", "toNullable_1 AS k_2", "toNullable_2 AS s"]},
  {"id": "filter_7", "op": "filter", "input": "project_6", "condition": "isNull(k_2) OR (k > 0)"},
  {"id": "sort_8", "op": "sort", "input": "filter_7", "by": ["k ASC", "k_2 ASC", "s ASC"]},
  {"id": "project_9", "op": "project", "input": "sort_8", "columns": ["k AS a", "k_2 AS b", "s"]}]}$plan$;

DROP TABLE t_narrow;
DROP TABLE t_nullable;
