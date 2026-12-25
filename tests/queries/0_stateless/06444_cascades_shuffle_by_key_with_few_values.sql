-- The rows with equal values in the shuffle keys are on one node, so a shuffle by a key with two values uses two nodes
-- of eight. Without this in the cost, the planner takes such a key when it saves another shuffle.

DROP TABLE IF EXISTS t_few_values;
DROP TABLE IF EXISTS t_few_values_right;
-- A sparse column has another size, and the expected plans depend on the row width.
CREATE TABLE t_few_values (a UInt64, b UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1;
CREATE TABLE t_few_values_right (a UInt64, w UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_few_values SELECT number, number % 2, number FROM numbers(1000);
INSERT INTO t_few_values_right SELECT number % 2, number FROM numbers(1000);

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, max_rows_to_group_by = 0;
SET query_plan_enable_optimizations = 1, optimize_read_in_order = 0, optimize_aggregation_in_order = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'auto';
-- In ClickHouse Cloud a scan on shared storage is replaced by `ReadFromMergeTreeAtWorker`.
SET distributed_plan_prefer_replicas_over_workers = 1;
SET param__internal_cascades_cluster_node_count = 8;
-- The expected plans depend on the cost model, so the test sets its values.
SET param__internal_cascades_cost_config = '{"row_cost": 10, "network_weight": 3.9, "hash_table_build_factor": 4, "sequential_weight": 32, "exchange_fixed_overhead": 10000, "task_start_overhead": 4000}';

SELECT '-- `b` has two values: the shuffle is not by `b` alone';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 1000000000, "distinct_keys": {"a": 500000000, "b": 2}}}';
EXPLAIN fragments = 1 SELECT sum(m) FROM (SELECT b, max(s) AS m FROM (SELECT a, b, sum(v) AS s FROM t_few_values GROUP BY a, b) GROUP BY b);

SELECT '-- `b` has many values: one shuffle by `b` is enough for both aggregations';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 1000000000, "distinct_keys": {"a": 500000000, "b": 500000000}}}';
EXPLAIN fragments = 1 SELECT sum(m) FROM (SELECT b, max(s) AS m FROM (SELECT a, b, sum(v) AS s FROM t_few_values GROUP BY a, b) GROUP BY b);

SELECT '-- a join key with two values on one side: the rows of the other side are on all nodes';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 1000000000, "distinct_keys": {"a": 500000000}}, "t_few_values_right": {"cardinality": 500000000, "distinct_keys": {"a": 2}}}';
EXPLAIN fragments = 1 SELECT sum(v), sum(w) FROM t_few_values AS l JOIN t_few_values_right AS r ON l.a = r.a;

SELECT '-- outer joins by a key with two values on both sides: a shuffle would use only two nodes';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 1000000000, "distinct_keys": {"a": 2}}, "t_few_values_right": {"cardinality": 3500000000, "distinct_keys": {"a": 2}}}';
EXPLAIN fragments = 1 SELECT sum(v), sum(w) FROM t_few_values AS l ANY LEFT JOIN t_few_values_right AS r ON l.a = r.a SETTINGS query_plan_join_swap_table = 'false';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 1000000000, "distinct_keys": {"a": 2}}, "t_few_values_right": {"cardinality": 280000000, "distinct_keys": {"a": 2}}}';
EXPLAIN fragments = 1 SELECT sum(v), sum(w) FROM t_few_values AS l ANY RIGHT JOIN t_few_values_right AS r ON l.a = r.a SETTINGS query_plan_join_swap_table = 'false';
SET param__internal_join_table_stat_hints = '{"t_few_values": {"cardinality": 12000000, "distinct_keys": {"a": 2}}, "t_few_values_right": {"cardinality": 2, "distinct_keys": {"a": 2}}}';
EXPLAIN fragments = 1 SELECT sum(v), sum(w) FROM t_few_values AS l FULL JOIN t_few_values_right AS r ON l.a = r.a SETTINGS query_plan_join_swap_table = 'false';

SELECT '-- the results';
SELECT b, max(s) FROM (SELECT a, b, sum(v) AS s FROM t_few_values GROUP BY a, b) GROUP BY b ORDER BY b;
SELECT sum(v), sum(w) FROM t_few_values AS l JOIN t_few_values_right AS r ON l.a = r.a;
SELECT sum(v), sum(w) FROM t_few_values AS l FULL JOIN t_few_values_right AS r ON l.a = r.a;

DROP TABLE t_few_values;
DROP TABLE t_few_values_right;
