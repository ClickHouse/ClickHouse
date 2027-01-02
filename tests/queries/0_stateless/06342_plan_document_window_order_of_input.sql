-- A `window` node of a plan document does not sort: the rows of its input must come in the order of the node, with
-- all rows of a partition in one stream. The server finds the order of the rows with the rules that it has for the
-- plan of a query, and it refuses a document when these rules do not show the order that a node needs.

DROP TABLE IF EXISTS t_doc_visits;

CREATE TABLE t_doc_visits (v_city String, v_day UInt32, v_total UInt64) ENGINE = MergeTree ORDER BY v_total;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_visits;
INSERT INTO t_doc_visits SELECT 'c' || toString(number % 3), intDiv(number, 3) % 5, number * 10 FROM numbers(30);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- two window nodes with different partition keys take the order of one sort node';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]}]}$plan$;

SELECT '-- its rows, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "limit": 8}]}$plan$;
SELECT v_city, v_day, v_total, sum(v_total) OVER (PARTITION BY v_city ORDER BY v_day, v_total),
    row_number() OVER (PARTITION BY v_city, v_day ORDER BY v_total)
FROM t_doc_visits ORDER BY v_city, v_day, v_total LIMIT 8;

SELECT '-- the order goes through project nodes that give the columns other names, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city"]},
  {"id": "p1", "op": "project", "input": "o", "columns": ["v_city AS city", "v_day AS day", "v_total AS total"]},
  {"id": "w1", "op": "window", "input": "p1", "partition_by": ["city"], "order_by": ["day ASC", "total ASC"],
   "functions": ["sum(total) AS running"]},
  {"id": "p2", "op": "project", "input": "w1", "columns": ["city", "day", "total", "running * 2 AS twice"]},
  {"id": "w2", "op": "window", "input": "p2", "partition_by": ["city"], "order_by": ["day ASC"],
   "functions": ["max(twice) AS largest"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["city ASC", "day ASC", "total ASC"], "limit": 4}]}$plan$;
SELECT v_city, v_day, v_total, twice, max(twice) OVER (PARTITION BY v_city ORDER BY v_day)
FROM (SELECT v_city, v_day, v_total, 2 * sum(v_total) OVER (PARTITION BY v_city ORDER BY v_day, v_total) AS twice FROM t_doc_visits)
ORDER BY v_city, v_day, v_total LIMIT 4;

SELECT '-- the input of the window node has no order';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_total ASC"],
   "functions": ["sum(v_total) AS running"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the sort node sorts by other columns';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_total ASC"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC"],
   "functions": ["row_number() AS position"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the sort node gives the rows to threads by more keys, so a thread can have a part of a partition';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city", "v_day"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a project node between them computes a sort column again';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_city", "v_day % 2 AS v_day", "v_total"]},
  {"id": "w", "op": "window", "input": "p", "partition_by": ["v_city"], "order_by": ["v_day ASC"],
   "functions": ["sum(v_total) AS running"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a project node between them returns a copy of a sort column before the column, also below a limit';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_total ASC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_total AS copy", "v_total", "v_city AS city", "v_city"]},
  {"id": "l", "op": "limit", "input": "p", "limit": 3},
  {"id": "w", "op": "window", "input": "l", "partition_by": ["v_city"], "order_by": ["v_total ASC"],
   "functions": ["sum(copy) AS running"]}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_total ASC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_total", "v_total AS copy", "v_city"]},
  {"id": "l", "op": "limit", "input": "p", "limit": 3},
  {"id": "w", "op": "window", "input": "l", "partition_by": ["v_city"], "order_by": ["copy ASC"],
   "functions": ["sum(copy) AS running"]}]}$plan$;

SELECT '-- the copy does not have the order: it is of another column, or a fill node adds rows with other values of it';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_total ASC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_total", "v_day AS copy"]},
  {"id": "w", "op": "window", "input": "p", "order_by": ["copy ASC"], "functions": ["count() AS visits"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_total ASC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_total", "v_total AS copy"]},
  {"id": "f", "op": "fill", "input": "p", "by": ["v_total ASC WITH FILL STEP 5"]},
  {"id": "w", "op": "window", "input": "f", "order_by": ["copy ASC"], "functions": ["count() AS visits"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the planner puts the cast of `lag_lead_use_nulls` before the sort column: the document, its rows, then the query';
EXPLAIN plan_document = 1
SELECT lag(v_total) OVER (ORDER BY v_total) AS previous FROM t_doc_visits WHERE v_total < 30
SETTINGS lag_lead_use_nulls = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0, query_plan_execute_functions_after_sorting = 1;
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_total"], "filter": "v_total < 30"},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_total ASC"]},
  {"id": "c", "op": "project", "input": "o", "columns": ["_CAST(v_total, 'Nullable(UInt64)') AS _CAST_1", "v_total"]},
  {"id": "w", "op": "window", "input": "c", "order_by": ["v_total ASC"], "functions": ["lag(_CAST_1) AS lag_1"]},
  {"id": "p", "op": "project", "input": "w", "columns": ["lag_1 AS previous"]}]}$plan$ SETTINGS lag_lead_use_nulls = 1;
SELECT lag(v_total) OVER (ORDER BY v_total) AS previous FROM t_doc_visits WHERE v_total < 30 SETTINGS lag_lead_use_nulls = 1;

SELECT '-- the upper window node also takes the order when both nodes have the same partition keys, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_city ASC", "v_day ASC", "v_total ASC"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"], "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["row_number() AS position"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v_city ASC", "v_day ASC", "position ASC"]}]}$plan$;
SELECT v_city, v_day, v_total, sum(v_total) OVER w AS running, row_number() OVER w AS position FROM t_doc_visits
WINDOW w AS (PARTITION BY v_city ORDER BY v_day, v_total) ORDER BY v_city, v_day, position;

SELECT '-- a limit with ties: the order of sorted_by comes from the sort node, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_day DESC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v_day"]},
  {"id": "l", "op": "limit", "input": "p", "limit": 1, "with_ties": ["v_day DESC"]}]}$plan$;
SELECT v_day FROM t_doc_visits ORDER BY v_day DESC LIMIT 1 WITH TIES;

SELECT '-- a limit with ties above rows that do not have the order of sorted_by';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_day", "v_total"]},
  {"id": "l", "op": "limit", "input": "r", "limit": 1, "with_ties": ["v_day DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_day", "v_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v_total ASC"]},
  {"id": "l", "op": "limit", "input": "o", "limit": 1, "with_ties": ["v_day DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the document of a query with two windows and one sort in the plan';
EXPLAIN plan_document = 1
SELECT v_total, sum(v_total) OVER (PARTITION BY v_city ORDER BY v_day, v_total) AS running,
    count() OVER (PARTITION BY v_city ORDER BY v_day) AS visits
FROM t_doc_visits
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the plan of a query can have an expression between a window step and its sort: the document has it there too';
EXPLAIN plan_document = 1
SELECT rank() OVER (ORDER BY v_total % 7) AS by_seven, rank() OVER (ORDER BY v_total % 4) AS by_four FROM t_doc_visits
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0, query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

SELECT '-- in a plan for a cluster the two window nodes also take the order of one sort node';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "o", "op": "sort", "input": "g", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]}]}$plan$;

SELECT '-- its rows';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "o", "op": "sort", "input": "g", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "partition_by": ["v_city"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "limit": 8}]}$plan$;

SELECT '-- in a plan for a cluster a window node above rows that have no order';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "r", "kind": "shuffle", "keys": ["v_city"]},
  {"id": "w", "op": "window", "input": "sh", "partition_by": ["v_city"], "order_by": ["v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "g", "op": "exchange", "input": "w", "kind": "gather"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_visits;

-- ------------------------------------------------------------

-- A `gather` exchange with `sorted_by` merges the sorted rows of the tasks, so a window above it needs no other sort.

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
