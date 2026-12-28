-- `max_rows_to_group_by` limits the groups of the whole query. With an aggregation in two phases each task would only count its
-- own groups, so such a plan document is refused, as an aggregation in more than one task is.

DROP TABLE IF EXISTS t_group_limit;
CREATE TABLE t_group_limit (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_group_limit SELECT number FROM numbers(100);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 30, group_by_overflow_mode = 'throw';

SET distributed_aggregation_memory_efficient = 0;
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_group_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "a", "op": "aggregate", "input": "r", "phase": "partial", "keys": ["x"], "aggregates": ["count() AS n"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"},
  {"id": "f", "op": "aggregate", "input": "g", "phase": "final"},
  {"id": "c", "op": "aggregate", "input": "f", "aggregates": ["count() AS groups"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SET distributed_aggregation_memory_efficient = 1;
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_group_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "a", "op": "aggregate", "input": "r", "phase": "partial", "keys": ["x"], "aggregates": ["count() AS n"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"},
  {"id": "f", "op": "aggregate", "input": "g", "phase": "final"},
  {"id": "c", "op": "aggregate", "input": "f", "aggregates": ["count() AS groups"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- the aggregation in one task has the limit';
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_group_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "keys": ["x"], "aggregates": ["count() AS n"]},
  {"id": "c", "op": "aggregate", "input": "a", "aggregates": ["count() AS groups"]}]}$plan$; -- { serverError TOO_MANY_ROWS }

SELECT '-- two phases without the limit';
SET max_rows_to_group_by = 0;
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_group_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "a", "op": "aggregate", "input": "r", "phase": "partial", "keys": ["x"], "aggregates": ["count() AS n"]},
  {"id": "g", "op": "exchange", "input": "a", "kind": "gather"},
  {"id": "f", "op": "aggregate", "input": "g", "phase": "final"},
  {"id": "c", "op": "aggregate", "input": "f", "aggregates": ["count() AS groups"]}]}$plan$;

DROP TABLE t_group_limit;
