-- A `limit_by` node of a plan document is `LIMIT n [OFFSET m] BY columns`: from the rows that have the same values
-- of the columns it returns the first ones, in the order of its input. In a plan for one node the server finds
-- this order from the `sort` node below. Above a gather the node gets the order from its `sorted_by` field.

DROP TABLE IF EXISTS t_doc_visits;
DROP TABLE IF EXISTS t_doc_cities;

CREATE TABLE t_doc_visits (v_id UInt64, v_city String, v_score UInt64) ENGINE = MergeTree ORDER BY v_id;
CREATE TABLE t_doc_cities (c_name String, c_country String) ENGINE = MergeTree ORDER BY c_name;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_visits;
SYSTEM STOP MERGES t_doc_cities;
-- All scores are different, so the sort gives one order.
INSERT INTO t_doc_visits SELECT number, 'c' || toString(number % 4), (number * 7) % 20 FROM numbers(20);
INSERT INTO t_doc_cities VALUES ('c0', 'x'), ('c1', 'x'), ('c2', 'y');

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the two rows of each city with the highest scores, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["v_city"], "limit": 2}]}$plan$;
SELECT v_id, v_city, v_score FROM t_doc_visits ORDER BY v_score DESC LIMIT 2 BY v_city;

SELECT '-- with an offset: the third row of each city, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["v_city"], "limit": 1, "offset": 2}]}$plan$;
SELECT v_id, v_city, v_score FROM t_doc_visits ORDER BY v_score DESC LIMIT 1 OFFSET 2 BY v_city;

SELECT '-- two columns: the first row of each city among the ids below 10 and among the others';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["v_id", "v_city", "intDiv(v_id, 10) AS tens"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["v_id ASC"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["v_city", "tens"], "limit": 1}]}$plan$;

SELECT '-- the plan has the sort and one `LimitBy` step';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["v_city"], "limit": 2}]}$plan$;

SELECT '-- the document of a query with `LIMIT BY`';
EXPLAIN plan_document = 1 SELECT v_id, v_city FROM t_doc_visits ORDER BY v_score DESC LIMIT 1 OFFSET 2 BY v_city
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0;

SELECT '-- a column that the input does not have';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["v_score"], "limit": 2}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- an expression is not a column of the input';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["upper(v_city)"], "limit": 2}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the node needs the columns and the limit';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": [], "limit": 2}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["v_city"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- an element of `sorted_by` is a column with a direction';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["v_city"], "limit": 2,
   "sorted_by": ["v_score + 1"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a runtime filter cannot drop rows below the node: the node would return other rows of a city';
RUN PLAN $plan${"version": 1, "result": "j", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city"],
   "apply_runtime_filters": [{"id": "rf", "key": "v_city"}]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["v_id"], "limit": 1},
  {"id": "c", "op": "read", "table": "t_doc_cities", "columns": ["c_name", "c_country"]},
  {"id": "j", "op": "join", "inputs": ["l", "c"], "on": "v_city = c_name",
   "build_runtime_filters": [{"id": "rf", "key": "c_name"}]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- each node of a cluster sorts its rows, a gather merges them, one node applies the limit';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"], "mode": "parallel"},
  {"id": "p", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "g", "op": "exchange", "input": "p", "kind": "gather", "sorted_by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "g", "by": ["v_city"], "limit": 2, "sorted_by": ["v_score DESC"]}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"], "mode": "parallel"},
  {"id": "p", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "g", "op": "exchange", "input": "p", "kind": "gather", "sorted_by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "g", "by": ["v_city"], "limit": 2, "sorted_by": ["v_score DESC"]}]}$plan$;

-- With this limit the node saves its rows on disk and reads them back city by city.
SET max_bytes_before_external_limit_by = 1;

SELECT '-- the node saves rows on disk: `sorted_by` keeps the order of the gather, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"], "mode": "parallel"},
  {"id": "p", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "g", "op": "exchange", "input": "p", "kind": "gather", "sorted_by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "g", "by": ["v_city"], "limit": 2, "sorted_by": ["v_score DESC"]}]}$plan$;
SELECT v_id, v_city, v_score FROM t_doc_visits ORDER BY v_score DESC LIMIT 2 BY v_city;

SELECT '-- the same in a plan for one node: the server finds the order of the sort below';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_visits", "columns": ["v_id", "v_city", "v_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_score DESC"]},
  {"id": "l", "op": "limit_by", "input": "s", "by": ["v_city"], "limit": 2}]}$plan$;

DROP TABLE t_doc_visits;
DROP TABLE t_doc_cities;
