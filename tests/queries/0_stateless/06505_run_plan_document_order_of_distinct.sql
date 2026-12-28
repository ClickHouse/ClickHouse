-- A `distinct` node at the end of a document returns its rows in the order of its input, also after it saved rows on disk.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, param__internal_cascades_cluster_node_count = 4;
SET max_rows_in_distinct = 0, max_bytes_in_distinct = 0;
SET max_bytes_before_external_distinct = 1, max_bytes_ratio_before_external_distinct = 0;
SET max_threads = 1, max_block_size = 17;

DROP TABLE IF EXISTS distinct_values;
CREATE TABLE distinct_values (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 10;
INSERT INTO distinct_values SELECT number FROM numbers(200);

SELECT 'the distinct node is the result';
RUN PLAN $plan${"version": 1, "result": "d", "nodes": [
  {"id": "r", "op": "read", "table": "distinct_values", "columns": ["x"], "filter": "x % 20 = 3", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["x DESC"]},
  {"id": "d", "op": "distinct", "input": "g"}]}$plan$ SETTINGS make_distributed_plan = 1;

SELECT 'a project node is above it';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "distinct_values", "columns": ["x"], "filter": "x % 20 = 3", "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x DESC"]},
  {"id": "g", "op": "exchange", "input": "s", "kind": "gather", "sorted_by": ["x DESC"]},
  {"id": "d", "op": "distinct", "input": "g"},
  {"id": "p", "op": "project", "input": "d", "columns": ["x + 1000 AS y"]}]}$plan$ SETTINGS make_distributed_plan = 1;

DROP TABLE distinct_values;
