-- A `window` node of a plan document with `"sorted_input": true` does not sort: the document says that the rows of
-- its input come in the order of the node. The server checks that: the input must be a `window` node that sorts by
-- the same columns first and has no more partition keys than the node above.

DROP TABLE IF EXISTS t_doc_visits;

CREATE TABLE t_doc_visits (v_city String, v_day UInt32, v_total UInt64) ENGINE = MergeTree ORDER BY v_total;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_visits;
INSERT INTO t_doc_visits SELECT 'c' || toString(number % 3), intDiv(number, 3) % 5, number * 10 FROM numbers(30);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the upper node takes the order of the lower node: the plan has one sort';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"], "sorted_input": true}]}$plan$;

SELECT '-- its rows, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"], "sorted_input": true},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "limit": 8}]}$plan$;
SELECT v_city, v_day, v_total, sum(v_total) OVER (PARTITION BY v_city ORDER BY v_day, v_total),
    row_number() OVER (PARTITION BY v_city, v_day ORDER BY v_total)
FROM t_doc_visits ORDER BY v_city, v_day, v_total LIMIT 8;

SELECT '-- without the field each node sorts';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]}]}$plan$;

SELECT '-- the lower node has more partition keys, so a thread can have a part of a partition of the upper node';
RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"], "sorted_input": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the lower node sorts by other columns';
RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w1", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city"], "order_by": ["v_day ASC"],
   "functions": ["row_number() AS position"], "sorted_input": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the input is not a window node';
RUN PLAN $plan${"version": 1, "result": "w", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"]},
  {"id": "w", "op": "window", "input": "r", "partition_by": ["v_city"], "order_by": ["v_total ASC"],
   "functions": ["sum(v_total) AS running"], "sorted_input": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the document of a query whose second window has no sort in the plan';
EXPLAIN plan_document = 1
SELECT v_total, sum(v_total) OVER (PARTITION BY v_city ORDER BY v_day, v_total) AS running,
    count() OVER (PARTITION BY v_city ORDER BY v_day) AS visits
FROM t_doc_visits
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0;

SELECT '-- the plan of a query can have an expression between a window step and its sort: the node still sorts';
EXPLAIN plan_document = 1
SELECT rank() OVER (ORDER BY v_total % 7) AS by_seven, rank() OVER (ORDER BY v_total % 4) AS by_four FROM t_doc_visits
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0,
    query_plan_reuse_storage_ordering_for_window_functions = 0, query_plan_execute_functions_after_sorting = 1;

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- in a plan for a cluster the upper node also takes the order of the lower node';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "w2", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "w1", "op": "window", "input": "g", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"], "sorted_input": true}]}$plan$;

SELECT '-- its rows';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_city", "v_day", "v_total"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "w1", "op": "window", "input": "g", "partition_by": ["v_city"], "order_by": ["v_day ASC", "v_total ASC"],
   "functions": ["sum(v_total) AS running"]},
  {"id": "w2", "op": "window", "input": "w1", "partition_by": ["v_city", "v_day"], "order_by": ["v_total ASC"],
   "functions": ["row_number() AS position"], "sorted_input": true},
  {"id": "s", "op": "sort", "input": "w2", "by": ["v_city ASC", "v_day ASC", "v_total ASC"], "limit": 8}]}$plan$;

DROP TABLE t_doc_visits;
