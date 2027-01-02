-- A merge of aggregation states in one task takes the buckets of the states in their order, so the partial aggregation
-- must return them in this order, and then it cannot be adaptive. Behind a `shuffle` exchange the merge does not need it.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0, optimize_aggregation_in_order = 0, distributed_aggregation_memory_efficient = 1;
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 4194304;
SET group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000, max_bytes_before_external_group_by = 10000000000, max_bytes_ratio_before_external_group_by = 0;
SET max_threads = 4, max_block_size = 8192, collect_hash_table_stats_during_aggregation = 0, log_queries = 1;

DROP TABLE IF EXISTS bucket_order;
CREATE TABLE bucket_order (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1000;
INSERT INTO bucket_order SELECT number % 100000 + 10000000000, number FROM numbers(200000);

RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "bucket_order", "columns": ["k", "v"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "phase": "partial", "input": "r", "keys": ["k"], "aggregates": ["sum(v) AS s"]},
  {"id": "e", "op": "exchange", "kind": "shuffle", "input": "pa", "keys": ["k"]},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "e"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "fa"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(s) AS total"]}]}$plan$
SETTINGS log_comment = 'shuffle';

RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "bucket_order", "columns": ["k", "v"], "mode": "parallel"},
  {"id": "pa", "op": "aggregate", "phase": "partial", "input": "r", "keys": ["k"], "aggregates": ["sum(v) AS s"]},
  {"id": "e", "op": "exchange", "kind": "gather", "input": "pa"},
  {"id": "g", "op": "aggregate", "phase": "final", "input": "e"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(s) AS total"]}]}$plan$
SETTINGS log_comment = 'gather';

SYSTEM FLUSH LOGS query_log;

SELECT '-- is the partial aggregation adaptive in the tasks';
SELECT log_comment, sum(ProfileEvents['AdaptiveAggregationLocalFreezes']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment IN ('shuffle', 'gather')
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE bucket_order;

-- ------------------------------------------------------------

-- `max_rows_to_group_by` limits the groups of the whole query. With an aggregation in two phases each task would only count its
-- own groups, so such a plan document is refused, as an aggregation in more than one task is.

SET max_threads = DEFAULT, max_block_size = DEFAULT;

DROP TABLE IF EXISTS t_group_limit;
CREATE TABLE t_group_limit (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
INSERT INTO t_group_limit SELECT number FROM numbers(100);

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
