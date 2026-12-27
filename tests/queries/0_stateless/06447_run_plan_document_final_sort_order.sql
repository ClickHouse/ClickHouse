-- The final node of a sort in two phases takes the first rows of its input, so the exchanges between the two nodes must
-- keep the order of the partial node.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;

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
