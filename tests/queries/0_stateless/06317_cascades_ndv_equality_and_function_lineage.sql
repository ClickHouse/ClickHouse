-- The NDV that the Cascades statistics give a group key, seen in the row estimate of the aggregation
-- (`EXPLAIN estimates = 1`):
-- * after `v = 5` the key `v` has one value, whatever its NDV in the table was;
-- * `dateTrunc('month', d)` has at most as many values as `d`, although its first argument is a constant.

DROP TABLE IF EXISTS t_ndv_fixes;
CREATE TABLE t_ndv_fixes (k UInt32, v UInt32, d Date) ENGINE = MergeTree ORDER BY k
  SETTINGS auto_statistics_types = '';
INSERT INTO t_ndv_fixes SELECT number, number % 100, toDate('2026-01-01') + number % 30 FROM numbers(10000);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET max_rows_to_group_by = 0;
SET distributed_plan_fallback_to_local_execution = 0;
SET param__internal_cascades_cluster_node_count = 8;
SET param__internal_join_table_stat_hints = '{"t_ndv_fixes": {"cardinality": 600000000, "avg_row_bytes": 12, "distinct_keys": {"k": 600000000, "v": 100, "d": 30}}}';

SELECT '-- equality in a filter step';
EXPLAIN estimates = 1 SELECT v, count() FROM t_ndv_fixes WHERE v = 5 GROUP BY v SETTINGS optimize_move_to_prewhere = 0;

SELECT '-- equality in PREWHERE';
EXPLAIN estimates = 1 SELECT v, count() FROM t_ndv_fixes PREWHERE v = 5 GROUP BY v;

SELECT '-- dateTrunc of a column';
EXPLAIN estimates = 1 SELECT dateTrunc('month', d) AS m, count() FROM t_ndv_fixes GROUP BY m;

DROP TABLE t_ndv_fixes;
