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

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the first 2 rows and the 2 rows that are equal to the last of them, then the same query';
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": true, "sorted_by": ["s_score DESC"]},
  {"id": "o", "op": "sort", "input": "l", "by": ["s_id"]}]}$plan$;
SELECT * FROM (SELECT s_id, s_score FROM t_doc_ties ORDER BY s_score DESC LIMIT 2 WITH TIES) ORDER BY s_id;

SELECT '-- with an offset: 2 rows of the first score and all rows of the next score, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 3, "offset": 2, "with_ties": true, "sorted_by": ["s_score DESC"]},
  {"id": "a", "op": "aggregate", "input": "l", "aggregates": ["count() AS c", "sum(s_score) AS scores"]}]}$plan$;
SELECT count(), sum(s_score) FROM (SELECT s_id, s_score FROM t_doc_ties ORDER BY s_score DESC LIMIT 3 OFFSET 2 WITH TIES);

SELECT '-- the sort below knows the limit, so it does not keep all rows';
-- With the setting the read gets one more expression: the condition that drops rows which cannot be in the result.
EXPLAIN RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": true, "sorted_by": ["s_score DESC"]}]}$plan$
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
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": true, "sorted_by": ["s_score DESC"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- a plan for a cluster: the sort and the limit above the rows of all nodes';
RUN PLAN $plan${"version": 1, "result": "o", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_ties", "columns": ["s_id", "s_score"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_score DESC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 2, "with_ties": true, "sorted_by": ["s_score DESC"]},
  {"id": "o", "op": "sort", "input": "l", "by": ["s_id"]}]}$plan$;

DROP TABLE t_doc_ties;
