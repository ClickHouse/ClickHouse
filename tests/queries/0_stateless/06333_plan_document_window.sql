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

-- ------------------------------------------------------------

-- The sort of the rows for a window is a `sort` node of a plan document, as it is a step of the plan. So an expression
-- that the plan runs between that sort and the window step is a node between the two nodes, and it gets the rows in
-- the same order as in the plan. With `partition_by` the `sort` node gives each thread all rows of some partitions.

DROP TABLE IF EXISTS t_window_sort;

CREATE TABLE t_window_sort (v UInt64, f Float64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_window_sort VALUES (5, 0.), (4, -0.), (3, 1.), (2, 1.), (1, 2.);

SELECT '-- the plan runs rowNumberInBlock above the sort for the window: the document has a project node there';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the rows of that document, then of the query';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"]},
  {"id": "p1", "op": "project", "input": "o", "columns": ["v", "rowNumberInBlock() AS n"]},
  {"id": "w", "op": "window", "input": "p1", "order_by": ["v ASC"], "functions": ["sum(n) AS s"]},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_execute_functions_after_sorting = 1;

SELECT '-- the document of the same query when the plan runs the function below the sort';
EXPLAIN plan_document = 1
SELECT v, sum(rowNumberInBlock()) OVER (ORDER BY v) AS s FROM t_window_sort
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 0,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- a partition key that is an expression is a column of a project node below the sort node, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["v", "v % 2 AS half"]},
  {"id": "o", "op": "sort", "input": "p", "by": ["half ASC", "v ASC"], "partition_by": ["half"]},
  {"id": "w1", "op": "window", "input": "o", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["row_number() AS first"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["half"], "order_by": ["v ASC"],
   "functions": ["count() AS second"]},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v ASC"]}]}$plan$;
SELECT v, v % 2 AS half, row_number() OVER (PARTITION BY half ORDER BY v), count() OVER (PARTITION BY half ORDER BY v)
FROM t_window_sort ORDER BY v;

SELECT '-- sort nodes for a window that are not correct';
-- The columns of `partition_by` are not the first columns of `by`.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC", "f ASC"], "partition_by": ["f"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v % 2 ASC", "v ASC"], "partition_by": ["v"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The values `-0.` and `0.` are equal, but they would go to different threads.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["f ASC", "v ASC"], "partition_by": ["f"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- The sort of a window returns all rows.
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"], "partition_by": ["v"], "limit": 2}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a partition key of the type Float64: one stream has all rows, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_sort", "columns": ["v", "f"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["f ASC", "v ASC"]},
  {"id": "w", "op": "window", "input": "o", "partition_by": ["f"], "order_by": ["v ASC"], "functions": ["count() AS c"]},
  {"id": "s", "op": "sort", "input": "w", "by": ["v ASC"]}]}$plan$;
SELECT v, f, count() OVER (PARTITION BY f ORDER BY v) FROM t_window_sort ORDER BY v;

DROP TABLE t_window_sort;

-- ------------------------------------------------------------

-- `blockSize` and `blockSerializedSize` have no state, but their values change with the blocks, and a sort makes other
-- blocks. A plan document has a node for each step of the plan, so such a function runs in the same place as in the
-- plan of the query: above the sort for a window, or between the sort and the step of `WITH FILL`.

DROP TABLE IF EXISTS t_window_blocks;

-- Each row is in a partition of its own, so the table gives blocks of one row and no merge changes that.
CREATE TABLE t_window_blocks (v UInt64) ENGINE = MergeTree PARTITION BY v ORDER BY tuple();
INSERT INTO t_window_blocks SELECT number FROM numbers(6);

-- The values of `blockSize` are the sizes of the blocks, so the test needs the same blocks in each run.
SET max_threads = 1, max_block_size = 65409, optimize_read_in_order = 0, query_plan_reuse_storage_ordering_for_window_functions = 0;

SELECT '-- the plan runs blockSize above the sort for the window: the document has a project node there';
EXPLAIN plan_document = 1
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the rows of that document, then of the query: the sort returns one block of 6 rows';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v ASC"]},
  {"id": "p1", "op": "project", "input": "o", "columns": ["v", "blockSize() AS b"]},
  {"id": "w", "op": "window", "input": "p1", "order_by": ["v ASC"], "functions": ["sum(b) AS s"]},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_execute_functions_after_sorting = 1;

SELECT '-- the same with blockSize below the sort: the function gets the blocks of one row of the table, then the query';
RUN PLAN $plan${"version": 1, "result": "p2", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "p1", "op": "project", "input": "r", "columns": ["v", "blockSize() AS b"]},
  {"id": "o", "op": "sort", "input": "p1", "by": ["v ASC"]},
  {"id": "w", "op": "window", "input": "o", "order_by": ["v ASC"], "functions": ["sum(b) AS s"]},
  {"id": "p2", "op": "project", "input": "w", "columns": ["v", "s"]}]}$plan$;
SELECT v, sum(blockSize()) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_execute_functions_after_sorting = 0;

SELECT '-- the plan runs blockSerializedSize above the sort for the window';
EXPLAIN plan_document = 1
SELECT v, sum(blockSerializedSize(v)) OVER (ORDER BY v) AS s FROM t_window_blocks
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1,
    query_plan_enable_multithreading_after_window_functions = 1;

SELECT '-- the plan runs blockSize between the sort and the step of WITH FILL';
EXPLAIN plan_document = 1
SELECT v, blockSize() AS b FROM t_window_blocks ORDER BY v DESC WITH FILL
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1,
    query_plan_execute_functions_after_sorting = 1, max_block_size = 4;

SELECT '-- the rows of that document, then of the query: the sort returns blocks of 4 rows';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_window_blocks", "columns": ["v"]},
  {"id": "o", "op": "sort", "input": "r", "by": ["v DESC"]},
  {"id": "p", "op": "project", "input": "o", "columns": ["v", "blockSize() AS b"]},
  {"id": "f", "op": "fill", "input": "p", "by": ["v DESC WITH FILL"]}]}$plan$ SETTINGS max_block_size = 4;
SELECT v, blockSize() AS b FROM t_window_blocks ORDER BY v DESC WITH FILL
SETTINGS query_plan_execute_functions_after_sorting = 1, max_block_size = 4;

DROP TABLE t_window_blocks;
