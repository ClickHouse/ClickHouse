-- A function such as `now` has one value in a query. The server plans each node of a document on its own, and all of
-- them get the same value too. `now64(9)` has nanoseconds, so two calls at different times would have different values.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS now_rows;
CREATE TABLE now_rows (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 100;
INSERT INTO now_rows SELECT number FROM numbers(1000);
SYSTEM STOP MERGES now_rows;

SELECT '-- two nodes and a scalar: rows, rows with another value in the second node, rows with another value in the scalar';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "one", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "__plan_scalar_now", "op": "project", "input": "one", "columns": ["now64(9) AS n"]},
  {"id": "r", "op": "read", "table": "now_rows", "columns": ["x"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["now64(9) AS first"]},
  {"id": "q", "op": "project", "input": "p", "scalars": ["__plan_scalar_now"],
   "columns": ["first", "now64(9) AS second", "__plan_scalar_now AS third"]},
  {"id": "a", "op": "aggregate", "input": "q",
   "aggregates": ["count() AS rows", "countIf(first != second) AS other_second", "countIf(first != third) AS other_third"]}]}$plan$;

SELECT '-- the tasks of a distributed plan and the node above the gather';
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;
SET make_distributed_plan = 1, distributed_plan_default_reader_bucket_count = 4;
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "now_rows", "columns": ["x"], "mode": "parallel"},
  {"id": "p", "op": "project", "input": "r", "columns": ["now64(9) AS first"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "p"},
  {"id": "q", "op": "project", "input": "g", "columns": ["first", "now64(9) AS second"]},
  {"id": "a", "op": "aggregate", "input": "q",
   "aggregates": ["count() AS rows", "uniqExact(first) AS values", "countIf(first != second) AS other_second"]}]}$plan$;

DROP TABLE now_rows;
