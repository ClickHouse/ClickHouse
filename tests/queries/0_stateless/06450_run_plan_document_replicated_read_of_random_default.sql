-- A part that was written before `ADD COLUMN` does not have the column, so each read fills it from its `DEFAULT`. With a
-- random default, each task of a replicated read would have other values for the same row, and the join would mix them.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS random_default_left;
DROP TABLE IF EXISTS random_default_right;
CREATE TABLE random_default_left (x UInt64, payload String) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 128, auto_statistics_types = '';
CREATE TABLE random_default_right (y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS auto_statistics_types = '';
INSERT INTO random_default_left SELECT number, repeat('a', 100) FROM numbers(20480);
INSERT INTO random_default_right SELECT number FROM numbers(4);
ALTER TABLE random_default_right ADD COLUMN z UInt64 DEFAULT rand64();
ALTER TABLE random_default_right ADD COLUMN depends_on_z UInt64 DEFAULT z + 1;

SELECT '-- a document with a replicated read of the column';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "random_default_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "random_default_right", "columns": ["y", "z"], "mode": "replicated"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "r"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(z) AS u"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the same with the columns that the part has';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "l", "op": "read", "table": "random_default_left", "columns": ["x"]},
  {"id": "r", "op": "read", "table": "random_default_right", "columns": ["y"], "mode": "replicated"},
  {"id": "s", "op": "exchange", "kind": "scatter", "input": "l", "keys": ["x"]},
  {"id": "j", "op": "join", "kind": "cross", "inputs": ["s", "r"]},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "uniqExact(y) AS u"]}]}$plan$;

SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_fallback_to_local_execution = 0;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
SET param__internal_join_table_stat_hints = '{"random_default_left": {"cardinality": 100000000}, "random_default_right": {"cardinality": 4}}';

SELECT '-- a distributed plan of a SQL query';
SELECT uniqExact(z), max(payload) = repeat('a', 100) FROM random_default_left JOIN random_default_right ON x % 4 = y;
SELECT uniqExact(depends_on_z), max(payload) = repeat('a', 100) FROM random_default_left JOIN random_default_right ON x % 4 = y;

SELECT '-- the column is in the part, so the read is replicated again';
ALTER TABLE random_default_right MATERIALIZE COLUMN z SETTINGS mutations_sync = 2, make_distributed_plan = 0;
EXPLAIN SELECT uniqExact(z), max(payload) FROM random_default_left JOIN random_default_right ON x % 4 = y
SETTINGS distributed_aggregation_memory_efficient = 1, query_plan_optimize_join_order_limit = 10;
SELECT uniqExact(z), max(payload) = repeat('a', 100) FROM random_default_left JOIN random_default_right ON x % 4 = y;

DROP TABLE random_default_left;
DROP TABLE random_default_right;
