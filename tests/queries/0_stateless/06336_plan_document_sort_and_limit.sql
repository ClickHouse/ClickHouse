-- A `fill` node of a plan document is the `WITH FILL` of `ORDER BY`: it adds rows between the rows of a `sort` node
-- below. On a cluster, a `sort` node without a limit sorts the rows of each node, and a gather `exchange` with
-- `sorted_by` merges them in this order.

DROP TABLE IF EXISTS t_doc_points;

CREATE TABLE t_doc_points (p_id UInt64, p_x UInt32, p_value UInt64) ENGINE = MergeTree ORDER BY p_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_points;
INSERT INTO t_doc_points SELECT number, number * 3, number * 10 FROM numbers(4);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The plans show where the filter of a `read` node runs.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- a fill node above a sort node, then the same query';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC", "p_value DESC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC WITH FILL FROM 0 TO 12 STEP 2", "p_value DESC"]}]}$plan$;
SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL FROM 0 TO 12 STEP 2, p_value DESC;

SELECT '-- the document of a query with `WITH FILL`';
EXPLAIN plan_document = 1 SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL FROM 0 TO 12 STEP 2
SETTINGS optimize_read_in_order = 0, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- fill nodes that are not correct';
-- The rows of the input do not come in the order of the node.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "f", "op": "fill", "input": "r", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_value ASC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- No element adds rows.
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC"]},
  {"id": "f", "op": "fill", "input": "s", "by": ["p_x ASC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }
-- Only a fill node adds rows.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x ASC WITH FILL STEP 2"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- `INTERPOLATE` has no form in a document';
EXPLAIN plan_document = 1
SELECT p_x, p_value FROM t_doc_points ORDER BY p_x WITH FILL STEP 2 INTERPOLATE (p_value AS p_value + 1); -- { serverError NOT_IMPLEMENTED }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

INSERT INTO t_doc_points SELECT number, number % 50, number FROM numbers(10, 2000);

SELECT '-- each node sorts its rows, a gather merges them, then the same query';
RUN PLAN $plan${"version": 1, "result": "top", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]},
  {"id": "top", "op": "limit", "input": "g", "limit": 5}]}$plan$;
SELECT p_x, p_value FROM t_doc_points WHERE p_value % 300 = 7 ORDER BY p_x DESC, p_value ASC LIMIT 5;

EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]}]}$plan$;

SELECT '-- the document of a plan from a document has the same operators and exchanges';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_points", "columns": ["p_x", "p_value"], "filter": "p_value % 300 = 7", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["p_x DESC", "p_value ASC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["p_x DESC", "p_value ASC"]}]}$plan$;

DROP TABLE t_doc_points;

-- ------------------------------------------------------------

-- A `sort` node of a plan document with a limit and an offset is the sort and the limit of
-- `ORDER BY ... LIMIT ... OFFSET ...`: it skips the first rows of the sort and returns the next ones.

DROP TABLE IF EXISTS t_doc_scores;

CREATE TABLE t_doc_scores (s_id UInt64, s_score UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_scores;
INSERT INTO t_doc_scores SELECT number, (number * 7) % 20 FROM numbers(20);

SELECT '-- the rows 4 to 6 of the sort, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC", "s_id ASC"], "limit": 3, "offset": 3}]}$plan$;
SELECT s_id, s_score FROM t_doc_scores ORDER BY s_score DESC, s_id LIMIT 3 OFFSET 3;

-- The plans show where the filter of a `read` node runs.

SELECT '-- the plan has one sort and one limit';
-- With the setting the read gets one more expression: the condition that drops rows which cannot be in the result.
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC", "s_id ASC"], "limit": 3, "offset": 3}]}$plan$
SETTINGS use_top_k_dynamic_filtering = 0;

SELECT '-- the document of a query with an offset';
EXPLAIN plan_document = 1 SELECT s_id FROM t_doc_scores ORDER BY s_score DESC, s_id LIMIT 3 OFFSET 3
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0;

SELECT '-- an offset without a limit';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"], "offset": 3}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.

SELECT '-- the sort above the rows of all nodes of a cluster';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_score DESC", "s_id ASC"], "limit": 3, "offset": 3}]}$plan$;

DROP TABLE t_doc_scores;

-- ------------------------------------------------------------

-- A `limit` node of a plan document with only an `offset` is `OFFSET m` without `LIMIT`: it drops the first rows of
-- its input and returns all the others.

DROP TABLE IF EXISTS t_doc_steps;

CREATE TABLE t_doc_steps (s_id UInt64, s_value UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_steps;
INSERT INTO t_doc_steps SELECT number, (number * 3) % 10 FROM numbers(10);

SELECT '-- all rows of the sort but the first 7, then the same query';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "s", "offset": 7}]}$plan$;
SELECT s_id, s_value FROM t_doc_steps ORDER BY s_value DESC OFFSET 7;

SELECT '-- an offset that is more than the number of rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 100}]}$plan$;

-- The plans show where the filter of a `read` node runs.

SELECT '-- the plan has an `Offset` step and no `Limit` step';
EXPLAIN actions = 0, compact = 0 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "s", "offset": 7}]}$plan$;

SELECT '-- the document of a query with `OFFSET` and no `LIMIT`';
EXPLAIN plan_document = 1 SELECT s_id FROM t_doc_steps ORDER BY s_value DESC OFFSET 7
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0;

SELECT '-- the node needs a limit or an offset';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r"}]}$plan$; -- { serverError BAD_ARGUMENTS }
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 0}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.

SELECT '-- each node of a cluster sorts its rows, a gather merges them, one node drops the first rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "g", "offset": 7}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_steps", "columns": ["s_id", "s_value"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_value DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["s_value DESC"]},
  {"id": "l", "op": "limit", "input": "g", "offset": 7}]}$plan$;

DROP TABLE t_doc_steps;

-- ------------------------------------------------------------

-- A `limit` node of a plan document with `"with_ties": true` is `LIMIT ... WITH TIES`: after its last row it also
-- returns the next rows of its input that are equal to that row in the columns of `sorted_by`.

DROP TABLE IF EXISTS t_doc_ties;

-- An `EXPLAIN` below shows the number of granules, so the two settings that set the size of a granule are fixed.
CREATE TABLE t_doc_ties (s_id UInt64, s_score UInt64) ENGINE = MergeTree ORDER BY s_id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_ties;
-- Each score has 4 rows.
INSERT INTO t_doc_ties SELECT number, intDiv(number, 4) FROM numbers(40);

SELECT '-- the first 2 rows and the 2 rows that are equal to the last of them, then the same query';
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": ["s_score DESC"]},
  {"id": "o", "op": "sort", "input": "l", "by": ["s_id"]}]}$plan$;
SELECT * FROM (SELECT s_id, s_score FROM t_doc_ties ORDER BY s_score DESC LIMIT 2 WITH TIES) ORDER BY s_id;

SELECT '-- with an offset: 2 rows of the first score and all rows of the next score, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 3, "offset": 2, "with_ties": ["s_score DESC"]},
  {"id": "a", "op": "aggregate", "input": "l", "aggregates": ["count() AS c", "sum(s_score) AS scores"]}]}$plan$;
SELECT count(), sum(s_score) FROM (SELECT s_id, s_score FROM t_doc_ties ORDER BY s_score DESC LIMIT 3 OFFSET 2 WITH TIES);

SELECT '-- the sort below knows the limit, so it does not keep all rows';
-- With the setting the read gets one more expression: the condition that drops rows which cannot be in the result.
EXPLAIN RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": ["s_score DESC"]}]}$plan$
SETTINGS use_top_k_dynamic_filtering = 0;

SELECT '-- the document of a query';
EXPLAIN plan_document = 1 SELECT s_id FROM t_doc_ties ORDER BY s_score DESC LIMIT 2 OFFSET 1 WITH TIES
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_read_in_order = 0;

SELECT '-- the node needs the columns to compare';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": true}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- and they are columns of its input';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_id"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": ["s_score DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.

SELECT '-- a plan for a cluster: the sort and the limit above the rows of all nodes';
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": ["s_score DESC"]},
  {"id": "o", "op": "sort", "input": "l", "by": ["s_id"]}]}$plan$;

DROP TABLE t_doc_ties;

-- ------------------------------------------------------------

-- The final node of a sort in two phases takes the first rows of its input, so the exchanges between the two nodes must
-- keep the order of the partial node.

DROP TABLE IF EXISTS final_sort;
CREATE TABLE final_sort (x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8;
INSERT INTO final_sort SELECT number FROM numbers(100);

SELECT '-- a gather merges the sorted rows of the tasks';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "final_sort", "columns": ["x"], "mode": "parallel"},
  {"id": "p", "op": "sort", "phase": "partial", "input": "r", "by": ["x DESC"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "f", "op": "sort", "phase": "final", "input": "g"}]}$plan$;

SELECT '-- a scatter mixes the rows';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "final_sort", "columns": ["x"]},
  {"id": "p", "op": "sort", "phase": "partial", "input": "r", "by": ["x DESC"], "limit": 5},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "p", "keys": ["x"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s"},
  {"id": "f", "op": "sort", "phase": "final", "input": "g"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a shuffle mixes the rows';
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "final_sort", "columns": ["x"], "mode": "parallel"},
  {"id": "p", "op": "sort", "phase": "partial", "input": "r", "by": ["x DESC"], "limit": 5},
  {"id": "s", "op": "exchange", "kind": "shuffle", "input": "p", "keys": ["x"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s"},
  {"id": "f", "op": "sort", "phase": "final", "input": "g"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE final_sort;
