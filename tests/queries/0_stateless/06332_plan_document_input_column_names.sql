-- A name in an expression of a node of a plan document is a column of the node's input. A column that the same node
-- returns under the name of an input column does not hide that input column.

DROP TABLE IF EXISTS t_doc_pairs;

CREATE TABLE t_doc_pairs (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_doc_pairs VALUES (1, 10), (2, 20);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- project: a new column uses an input column whose name another column takes';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a + 1 AS c"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a"]}]}$plan$;

SELECT '-- project: two columns change names';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a AS b"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["a"]}]}$plan$;

SELECT '-- aggregate: an aggregate takes the name of an input column that another aggregate uses';
RUN PLAN $plan${"version": 1, "result": "g", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"]},
  {"id": "g", "op": "aggregate", "input": "r", "keys": [], "aggregates": ["sum(b) AS a", "max(a) AS m"]}]}$plan$;

SELECT '-- the same on a cluster';
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_pairs", "columns": ["a", "b"], "mode": "parallel"},
  {"id": "p", "op": "project", "input": "r", "columns": ["b AS a", "a + 1 AS c"]},
  {"id": "x", "op": "exchange", "input": "p", "kind": "gather"},
  {"id": "s", "op": "sort", "input": "x", "by": ["a"]}]}$plan$;

DROP TABLE t_doc_pairs;
