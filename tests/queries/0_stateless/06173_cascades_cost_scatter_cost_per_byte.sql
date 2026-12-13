-- The parameter `scatter_cost_per_byte` of the Cascades cost config.
-- Network is free in both cases and the hash table build is expensive, so a shuffle join is the cheapest plan:
-- each node builds only its half of the table. With a high cost to split the rows of a shuffle, the plan
-- changes to a broadcast join, which has no shuffle. The costs of the two plans differ by a factor of 1.7 or more.

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
SET enable_join_runtime_filters = 0;
-- The two tables have equal sizes: without this, a random join order could swap the sides of the join.
SET query_plan_optimize_join_order_randomize = 0;
SET param__internal_cascades_cluster_node_count = 2;

DROP TABLE IF EXISTS t_cost_scatter_left;
DROP TABLE IF EXISTS t_cost_scatter_right;
CREATE TABLE t_cost_scatter_left (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_cost_scatter_right (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_cost_scatter_left SELECT number, repeat('a', 1000) FROM numbers(20000);
INSERT INTO t_cost_scatter_right SELECT number, repeat('b', 1000) FROM numbers(20000);

SELECT 'no cost to split the rows of a shuffle';
SET param__internal_cascades_cost_config = '{"network_weight": 0, "hash_table_build_factor": 100000}';
EXPLAIN SELECT max(l.s), max(r.s) FROM t_cost_scatter_left AS l INNER JOIN t_cost_scatter_right AS r ON l.k = r.k;

SELECT 'high cost to split the rows of a shuffle';
SET param__internal_cascades_cost_config = '{"network_weight": 0, "hash_table_build_factor": 100000, "scatter_cost_per_byte": 1000}';
EXPLAIN SELECT max(l.s), max(r.s) FROM t_cost_scatter_left AS l INNER JOIN t_cost_scatter_right AS r ON l.k = r.k;

SELECT 'a negative value is not accepted';
SET param__internal_cascades_cost_config = '{"scatter_cost_per_byte": -1}';
EXPLAIN SELECT max(l.s), max(r.s) FROM t_cost_scatter_left AS l INNER JOIN t_cost_scatter_right AS r ON l.k = r.k; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_cost_scatter_left;
DROP TABLE t_cost_scatter_right;
