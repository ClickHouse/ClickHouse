-- A `sort` node of a plan document with a limit and an offset is the sort and the limit of
-- `ORDER BY ... LIMIT ... OFFSET ...`: it skips the first rows of the sort and returns the next ones.

DROP TABLE IF EXISTS t_doc_scores;

CREATE TABLE t_doc_scores (s_id UInt64, s_score UInt64) ENGINE = MergeTree ORDER BY s_id;
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_doc_scores;
INSERT INTO t_doc_scores SELECT number, (number * 7) % 20 FROM numbers(20);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the rows 4 to 6 of the sort, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["s_score DESC", "s_id ASC"], "limit": 3, "offset": 3}]}$plan$;
SELECT s_id, s_score FROM t_doc_scores ORDER BY s_score DESC, s_id LIMIT 3 OFFSET 3;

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
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

SELECT '-- the sort above the rows of all nodes of a cluster';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_score DESC", "s_id ASC"], "limit": 3, "offset": 3}]}$plan$;

SELECT '-- a sort in two phases has no offset';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_scores", "columns": ["s_id", "s_score"], "mode": "parallel"},
  {"id": "p", "op": "sort", "input": "r", "by": ["s_score DESC", "s_id ASC"], "limit": 6, "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "p", "kind": "gather", "sorted_by": ["s_score DESC", "s_id ASC"]},
  {"id": "s", "op": "sort", "input": "g", "by": ["s_score DESC", "s_id ASC"], "limit": 6, "offset": 3, "phase": "final"}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_doc_scores;
