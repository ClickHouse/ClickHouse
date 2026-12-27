-- `WITH FILL` between a sort that keeps the first rows of each task and the limit. The first rows after the fill need only
-- the first rows before it, so the check of the exchange places must accept the plan. The new rows can break the order, so
-- it must refuse a plan that sorts the rows again.

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0, max_rows_to_group_by = 0;
SET param__internal_cascades_cluster_node_count = 4;
-- With one bucket only one task sorts the rows, and no task drops rows that another task needs.
SET distributed_plan_default_reader_bucket_count = 4;

DROP TABLE IF EXISTS t_fill_limit;
CREATE TABLE t_fill_limit (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY y SETTINGS index_granularity = 64;
INSERT INTO t_fill_limit SELECT 3 * number, cityHash64(number) FROM numbers(3000);

SET make_distributed_plan = 1, distributed_plan_fallback_to_local_execution = 0;

SET enable_cascades_optimizer = 0;
SELECT '-- rule-based planner';
SELECT groupArray(x) FROM (SELECT x FROM t_fill_limit ORDER BY x WITH FILL LIMIT 7 OFFSET 2);
SELECT groupArray(x) FROM (SELECT x FROM t_fill_limit ORDER BY x DESC WITH FILL STEP -1 LIMIT 5);
SELECT groupArray((k, x)) FROM (SELECT x % 7 AS k, x FROM t_fill_limit ORDER BY k, x WITH FILL STEP 7 LIMIT 5)
SETTINGS use_with_fill_by_sorting_prefix = 0;
SELECT groupArray((x, z)) FROM (SELECT x, x AS z FROM t_fill_limit ORDER BY x WITH FILL INTERPOLATE (z AS z + 100) LIMIT 5);

SET enable_cascades_optimizer = 1;
SELECT '-- Cascades';
SELECT groupArray(x) FROM (SELECT x FROM t_fill_limit ORDER BY x WITH FILL LIMIT 7 OFFSET 2);
SELECT groupArray(x) FROM (SELECT x FROM t_fill_limit ORDER BY x DESC WITH FILL STEP -1 LIMIT 5);

SET make_distributed_plan = 0, allow_experimental_query_plan_document = 1;

SELECT '-- documents';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_fill_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["x"]},
  {"id": "f", "op": "fill", "input": "g", "by": ["x WITH FILL"]},
  {"id": "l", "op": "limit", "input": "f", "limit": 5}]}$plan$;

-- The limit needs more rows than each task keeps
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_fill_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["x"]},
  {"id": "f", "op": "fill", "input": "g", "by": ["x WITH FILL"]},
  {"id": "l", "op": "limit", "input": "f", "limit": 6}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- No limit
RUN PLAN $plan${"version": 1, "result": "f", "nodes": [
  {"id": "r", "op": "read", "table": "t_fill_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["x"]},
  {"id": "f", "op": "fill", "input": "g", "by": ["x WITH FILL"]}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A sort above the fill
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_fill_limit", "columns": ["x"], "mode": "parallel"},
  {"id": "s", "op": "sort", "input": "r", "by": ["x"], "limit": 5},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "s", "sorted_by": ["x"]},
  {"id": "f", "op": "fill", "input": "g", "by": ["x WITH FILL"]},
  {"id": "t", "op": "sort", "input": "f", "by": ["x"], "limit": 5}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_fill_limit;
