-- A `window` node of a plan document adds one column for each window function. It does not sort: a `sort` node below
-- gives the rows in the order of the partition keys and then of the order elements.

DROP TABLE IF EXISTS t_doc_sales;

CREATE TABLE t_doc_sales (s_id UInt64, s_city String, s_day UInt32, s_total UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_sales;
INSERT INTO t_doc_sales SELECT number, 'c' || toString(number % 3), number % 5, number * 10 FROM numbers(15);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a partition, an order and a frame, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city", "s_day", "s_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "partition_by": ["s_city"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["s_city"], "order_by": ["s_day ASC", "s_total ASC"],
   "frame": "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW", "functions": ["sum(s_total) AS two_rows", "max(s_total) AS largest"]},
  {"id": "s", "op": "sort", "input": "w", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "limit": 6}]}$plan$;
SELECT s_city, s_day, s_total, sum(s_total) OVER w, max(s_total) OVER w FROM t_doc_sales
WINDOW w AS (PARTITION BY s_city ORDER BY s_day, s_total ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY s_city, s_day, s_total LIMIT 6;

SELECT '-- no partition and no order: one window with all rows';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_id", "s_total"], "filter": "s_id < 4"},
  {"id": "w", "op": "window", "input": "r", "functions": ["sum(s_total) AS total", "count() AS rows_of_window"]},
  {"id": "s", "op": "sort", "input": "w", "by": ["s_id ASC"]}]}$plan$;

-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- two window nodes with the same order above one sort node: the plan has one sort';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city", "s_day", "s_total"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["s_city ASC", "s_day ASC"], "partition_by": ["s_city"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["s_city"], "order_by": ["s_day ASC"],
   "functions": ["sum(s_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["s_city"], "order_by": ["s_day ASC"],
   "frame": "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW", "functions": ["avg(s_total) AS average"]}]}$plan$;

SELECT '-- the document of a query with a window function';
EXPLAIN plan_document = 1
SELECT s_city, s_day, rank() OVER (PARTITION BY s_city ORDER BY s_total DESC) AS position FROM t_doc_sales
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- a window without functions';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city"]},
  {"id": "w", "op": "window", "input": "r", "partition_by": ["s_city"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- the rows of one partition go to one node, each node sorts them and computes its windows, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city", "s_day", "s_total"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "r", "kind": "shuffle", "keys": ["s_city"]},
  {"id": "o", "op": "sort", "input": "sh", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "partition_by": ["s_city"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["s_city"], "order_by": ["s_day ASC", "s_total ASC"],
   "functions": ["sum(s_total) AS running"]},
  {"id": "g", "op": "exchange", "input": "w", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "limit": 6}]}$plan$;
SELECT s_city, s_day, s_total, sum(s_total) OVER (PARTITION BY s_city ORDER BY s_day, s_total) FROM t_doc_sales
ORDER BY s_city, s_day, s_total LIMIT 6;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city", "s_day", "s_total"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "r", "kind": "shuffle", "keys": ["s_city"]},
  {"id": "o", "op": "sort", "input": "sh", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "partition_by": ["s_city"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["s_city"], "order_by": ["s_day ASC", "s_total ASC"],
   "functions": ["sum(s_total) AS running"]},
  {"id": "g", "op": "exchange", "input": "w", "kind": "gather"}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_sales", "columns": ["s_city", "s_day", "s_total"], "mode": "parallel"},
  {"id": "sh", "op": "exchange", "input": "r", "kind": "shuffle", "keys": ["s_city"]},
  {"id": "o", "op": "sort", "input": "sh", "by": ["s_city ASC", "s_day ASC", "s_total ASC"], "partition_by": ["s_city"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["s_city"], "order_by": ["s_day ASC", "s_total ASC"],
   "functions": ["sum(s_total) AS running"]},
  {"id": "g", "op": "exchange", "input": "w", "kind": "gather"}]}$plan$;

DROP TABLE t_doc_sales;
