-- The split of `uniqExact` by the cost-based distributed optimizer recreates the other aggregates of the step as
-- `-State` and `-Merge`. With `aggregate_functions_skip_nan` their states must skip the rows with NaN, as the
-- original aggregates do.

DROP TABLE IF EXISTS t_skip_nan_split;
CREATE TABLE t_skip_nan_split (k UInt32, x UInt64, f Float64) ENGINE = MergeTree ORDER BY k
  SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi', ratio_of_defaults_for_sparse_serialization = 1;
-- a merge between planning and the worker read would invalidate the planned part names
SYSTEM STOP MERGES t_skip_nan_split;
INSERT INTO t_skip_nan_split SELECT number % 10, number % 500, if(number % 5 = 0, nan, 1.) FROM numbers(5000);

SET explain_query_plan_default = 'legacy';
SET aggregate_functions_skip_nan = 1;
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET distributed_plan_partial_aggregation_before_shuffle = 1;
SET distributed_plan_force_shuffle_aggregation = 0;
SET distributed_aggregation_memory_efficient = 1;
SET cascades_aggregation_pushdown = 0;
SET optimize_aggregation_in_order = 0;
-- the fusion of `sum`, `count` and `avg` changes the set of aggregates and so the plan chosen by the costs
SET optimize_syntax_fuse_functions = 1;
SET param__internal_cascades_cluster_node_count = 8;
SET param__internal_cascades_cost_config = '{"row_cost": 1, "network_weight": 1, "hash_table_build_factor": 2, "filter_column_read_weight": 0, "exchange_fixed_overhead": 3000, "task_start_overhead": 0}';
SET param__internal_join_table_stat_hints = '{"t_skip_nan_split": {"cardinality": 1000000000, "avg_row_bytes": 20, "distinct_keys": {"x": 100000000, "k": 100000000, "f": 100000000}}}';

SELECT '-- the split: an aggregation by x on every node, a shuffle by x, then the count';
EXPLAIN SELECT uniqExact(x), count(f), sum(f), avg(f), min(f), max(f), countIf(f, k < 5) FROM t_skip_nan_split SETTINGS cascades_distinct_aggregation_split = 1;

SELECT '-- without the split';
SELECT uniqExact(x), count(f), sum(f), avg(f), min(f), max(f), countIf(f, k < 5) FROM t_skip_nan_split SETTINGS cascades_distinct_aggregation_split = 0;
SELECT '-- with the split';
SELECT uniqExact(x), count(f), sum(f), avg(f), min(f), max(f), countIf(f, k < 5) FROM t_skip_nan_split SETTINGS cascades_distinct_aggregation_split = 1;
SELECT '-- with the split, NaN values are processed';
SELECT uniqExact(x), count(f), sum(f) FROM t_skip_nan_split SETTINGS cascades_distinct_aggregation_split = 1, aggregate_functions_skip_nan = 0;

DROP TABLE t_skip_nan_split;
