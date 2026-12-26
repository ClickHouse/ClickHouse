-- One element of the partition key gives the co-located layout, and another element is computed from two columns. The
-- smallest values of these columns in a part are from different rows, and for them the other element throws
-- (`intDiv(1, 0 + 0)`). So only the element of the layout must be computed for the values in the minmax index.

SET explain_query_plan_default = 'legacy';
SET enable_cascades_optimizer = 1;
SET make_distributed_plan = 1;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
-- The Fast test profile sets a non-zero max_rows_to_group_by, which keeps aggregations local.
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
-- The test pins full EXPLAIN outputs, so the randomized settings that shape these plans are pinned.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET optimize_move_to_prewhere = 1;
SET query_plan_merge_filters = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_remove_unused_columns = 1;
SET enable_join_transitive_predicates = 1;
SET optimize_aggregation_in_order = 0;
SET distributed_plan_partial_aggregation_before_shuffle = 1;
SET distributed_plan_force_shuffle_aggregation = 0;
SET cascades_aggregation_pushdown = 0;
SET param__internal_cascades_cluster_node_count = 4;

DROP TABLE IF EXISTS t_several_columns;
DROP TABLE IF EXISTS t_several_columns_right;

-- The cost of a read by partition value counts marks, so the tables pin their granularity.
CREATE TABLE t_several_columns (k UInt64, a UInt64, b UInt64)
ENGINE = MergeTree PARTITION BY (k % 8, intDiv(1, a + b)) ORDER BY tuple() SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_several_columns_right AS t_several_columns;
-- `a + b` is 1 in every row, `min(a) + min(b)` is 0.
INSERT INTO t_several_columns SELECT number % 2000, intDiv(number, 2000), 1 - intDiv(number, 2000) FROM numbers(4000);
INSERT INTO t_several_columns_right SELECT * FROM t_several_columns;

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_several_columns;
SYSTEM STOP MERGES t_several_columns_right;

-- The hints claim big tables, so that a plan on 4 nodes is cheaper than a plan on one node.
SET param__internal_join_table_stat_hints = '{"t_several_columns": {"cardinality": 1000000000, "avg_row_bytes": 24, "distinct_keys": {"k": 100000000}}, "t_several_columns_right": {"cardinality": 800000000, "avg_row_bytes": 24, "distinct_keys": {"k": 100000000}}}';
SET distributed_plan_use_partition_key_layout = 1;

SELECT '-- 1. GROUP BY: co-located';
EXPLAIN SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_several_columns GROUP BY k);
SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_several_columns GROUP BY k);
SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_several_columns GROUP BY k) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 2. join: co-located';
EXPLAIN SELECT count(), sum(l.a), sum(r.b) FROM t_several_columns AS l INNER JOIN t_several_columns_right AS r ON l.k = r.k;
SELECT count(), sum(l.a), sum(r.b) FROM t_several_columns AS l INNER JOIN t_several_columns_right AS r ON l.k = r.k;
SELECT count(), sum(l.a), sum(r.b) FROM t_several_columns AS l INNER JOIN t_several_columns_right AS r ON l.k = r.k SETTINGS make_distributed_plan = 0, query_plan_join_shard_by_pk_ranges = 0;

DROP TABLE t_several_columns;
DROP TABLE t_several_columns_right;
