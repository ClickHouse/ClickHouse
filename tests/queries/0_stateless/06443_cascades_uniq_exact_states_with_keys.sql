-- The planner counts the values in the `uniqExact` states of an aggregation with keys. Without this, a few groups with
-- hundreds of millions of values look like a few small rows, and all the states go to one node.

DROP TABLE IF EXISTS t_uniq_states;
DROP TABLE IF EXISTS t_uniq_states_dim;
CREATE TABLE t_uniq_states (d UInt32, l UInt32, x UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
CREATE TABLE t_uniq_states_dim (l UInt32, city UInt32) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';
INSERT INTO t_uniq_states SELECT number % 7, number % 10, number % 600 FROM numbers(3000);
INSERT INTO t_uniq_states_dim SELECT number, number % 3 FROM numbers(10);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;
SET query_plan_enable_optimizations = 1, optimize_aggregation_in_order = 0;
SET count_distinct_implementation = 'uniqExact';
SET distributed_plan_partial_aggregation_before_shuffle = 1, distributed_plan_force_shuffle_aggregation = 0;
SET distributed_aggregation_memory_efficient = 1;
SET cascades_aggregation_pushdown = 1;
SET enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_randomize = 0;
-- In ClickHouse Cloud a scan on shared storage is replaced by `ReadFromMergeTreeAtWorker`.
SET distributed_plan_prefer_replicas_over_workers = 1;
SET param__internal_cascades_cluster_node_count = 8;
-- The expected plans depend on the cost model, so the test sets its values.
SET param__internal_cascades_cost_config = '{"row_cost": 10, "network_weight": 3.9, "hash_table_build_factor": 4, "sequential_weight": 32, "exchange_fixed_overhead": 10000, "task_start_overhead": 4000}';
SET param__internal_join_table_stat_hints = '{"t_uniq_states": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"d": 1000, "l": 1000, "x": 500000000}}, "t_uniq_states_dim": {"cardinality": 1000, "avg_row_bytes": 8, "distinct_keys": {"l": 1000, "city": 1000}}}';

SELECT '-- many values in the states: a shuffle of the states';
EXPLAIN SELECT d, count(DISTINCT x) FROM t_uniq_states GROUP BY d;

SELECT '-- the aggregation below the join: a shuffle of the states';
EXPLAIN SELECT city, d, count(DISTINCT x) FROM t_uniq_states AS f JOIN t_uniq_states_dim AS r ON f.l = r.l GROUP BY city, d;

SELECT '-- few values in the states: the states go to one node';
SET param__internal_join_table_stat_hints = '{"t_uniq_states": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"d": 1000, "l": 1000, "x": 1000}}}';
EXPLAIN SELECT d, count(DISTINCT x) FROM t_uniq_states GROUP BY d;

SELECT '-- the results';
SET param__internal_join_table_stat_hints = '{"t_uniq_states": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"d": 1000, "l": 1000, "x": 500000000}}, "t_uniq_states_dim": {"cardinality": 1000, "avg_row_bytes": 8, "distinct_keys": {"l": 1000, "city": 1000}}}';
SELECT d, count(DISTINCT x) FROM t_uniq_states GROUP BY d ORDER BY d;
SELECT city, d, count(DISTINCT x) FROM t_uniq_states AS f JOIN t_uniq_states_dim AS r ON f.l = r.l GROUP BY city, d ORDER BY city, d LIMIT 5;

DROP TABLE t_uniq_states;
DROP TABLE t_uniq_states_dim;
