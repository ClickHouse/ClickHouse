-- `cascades_aggregation_pushdown` splits an aggregation into a partial one below a join and a merge-only one
-- above it. With `group_by_each_block_no_merge` the merge above the join would flush after every join-output
-- chunk, so the partial states duplicated by the join would not be recombined. The pushdown must not apply.
-- The setup is the same as in `04926_cascades_aggregation_pushdown`.

SET query_plan_remove_unused_joins = 0; -- The joins are what is tested, including the ones whose other side is not read

DROP TABLE IF EXISTS t_push_facts;
DROP TABLE IF EXISTS t_push_dims;

CREATE TABLE t_push_facts (key UInt32, value Int64) ENGINE = MergeTree ORDER BY key
  SETTINGS auto_statistics_types = '';
CREATE TABLE t_push_dims (key UInt32, name String) ENGINE = MergeTree ORDER BY key
  SETTINGS auto_statistics_types = '';
-- a merge between planning and the worker read would invalidate the planned part names
SYSTEM STOP MERGES t_push_facts;
SYSTEM STOP MERGES t_push_dims;

INSERT INTO t_push_facts SELECT number % 10, number FROM numbers(1000);
INSERT INTO t_push_dims SELECT number, concat('name_', toString(number)) FROM numbers(8);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET query_plan_optimize_join_order_randomize = 0;
-- the runtime-filter steps are part of the expected INNER JOIN plan shape, and whether the
-- filter moves into PREWHERE decides between a `Filter` and an `Expression` step in it
SET enable_join_runtime_filters = 1;
SET optimize_move_to_prewhere = 1;
-- the physical build-side choice, the runtime-filter row threshold and the pre-cascades
-- join-order pass (which attaches the row estimates) decide the pinned push-right shapes
-- (all three settings are randomized by the test harness)
SET query_plan_join_swap_table = 'auto';
SET join_runtime_filter_min_probe_rows = 1000;
SET query_plan_optimize_join_order_limit = 10;
SET param__internal_cascades_cluster_node_count = 4;
SET param__internal_join_table_stat_hints = '{"t_push_facts": {"cardinality": 100000000, "avg_row_bytes": 12, "distinct_keys": {"key": 100}}, "t_push_dims": {"cardinality": 1000, "avg_row_bytes": 20, "distinct_keys": {"key": 1000}}}';

-- `make_distributed_plan` keeps `group_by_each_block_no_merge` local with the memory-efficient merge.
SET distributed_aggregation_memory_efficient = 0;

-- The number of `Aggregating` steps below the join: 1 if the partial aggregation is pushed below it.
SELECT '-- without the setting, the partial aggregation is pushed below the join';
SELECT countIf(explain LIKE '%Aggregating%' AND n > (SELECT min(n) FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT count() FROM t_push_facts AS t1 LEFT JOIN t_push_dims AS t2 ON t1.key = t2.key GROUP BY t1.key)) WHERE explain LIKE '%Join%'))
FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT count() FROM t_push_facts AS t1 LEFT JOIN t_push_dims AS t2 ON t1.key = t2.key GROUP BY t1.key));

SELECT '-- with the setting, the aggregation stays above the join';
SELECT countIf(explain LIKE '%Aggregating%' AND n > (SELECT min(n) FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT count() FROM t_push_facts AS t1 LEFT JOIN t_push_dims AS t2 ON t1.key = t2.key GROUP BY t1.key SETTINGS group_by_each_block_no_merge = 1)) WHERE explain LIKE '%Join%'))
FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT count() FROM t_push_facts AS t1 LEFT JOIN t_push_dims AS t2 ON t1.key = t2.key GROUP BY t1.key SETTINGS group_by_each_block_no_merge = 1));

SELECT '-- the result with the setting';
SELECT sum(c), count() FROM (SELECT count() AS c FROM t_push_facts AS t1 LEFT JOIN t_push_dims AS t2 ON t1.key = t2.key GROUP BY t1.key SETTINGS group_by_each_block_no_merge = 1);

DROP TABLE t_push_facts;
DROP TABLE t_push_dims;
