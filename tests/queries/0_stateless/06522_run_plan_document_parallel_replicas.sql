-- Parallel replicas would replace a read or an aggregation of the document with other operators, so a document does not use them.

DROP TABLE IF EXISTS items;
CREATE TABLE items (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO items SELECT number, number % 3 FROM numbers(1000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3;
SET parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT '-- Replicas are added while a node is planned';
SET parallel_replicas_plan_based = 0;
EXPLAIN actions = 0, compact = 0, pretty = 0 RUN PLAN '{"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "items", "columns": ["v"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["v"], "aggregates": ["count() AS c"]}]}';

SELECT '-- Replicas are added to the whole plan';
SET parallel_replicas_plan_based = 1;
EXPLAIN actions = 0, compact = 0, pretty = 0 RUN PLAN '{"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "items", "columns": ["v"]},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["v"], "aggregates": ["count() AS c"]}]}';

SELECT '-- A document with exchanges';
SET distributed_plan_execute_locally = 1, param__internal_cascades_cluster_node_count = 4, max_rows_to_group_by = 0;
RUN PLAN '{"version": 1, "result": "total", "nodes": [
  {"id": "r", "op": "read", "table": "items", "columns": ["v"], "mode": "parallel"},
  {"id": "s", "op": "exchange", "input": "r", "kind": "shuffle", "keys": ["v"]},
  {"id": "a", "op": "aggregate", "input": "s", "keys": ["v"], "aggregates": ["count() AS c"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"},
  {"id": "total", "op": "sort", "input": "g", "by": ["v"]}]}' SETTINGS automatic_parallel_replicas_mode = 1;

DROP TABLE items;
