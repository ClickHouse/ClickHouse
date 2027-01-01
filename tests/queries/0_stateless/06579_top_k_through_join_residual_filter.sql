-- Join reordering moves `c = y` above the LEFT JOIN as its residual filter, so a preserved row can give no output row.
-- The top-N must not go below such a join.

DROP TABLE IF EXISTS t_residual_left;
DROP TABLE IF EXISTS t_residual_right;
DROP TABLE IF EXISTS t_residual_dim;

CREATE TABLE t_residual_left (a UInt32, x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT number, number % 100 FROM numbers(1000);
CREATE TABLE t_residual_right (b UInt32, y UInt32) ENGINE = MergeTree ORDER BY b AS SELECT number, if(number < 500, 7, 1) FROM numbers(1000);
CREATE TABLE t_residual_dim (d UInt32, c UInt32) ENGINE = MergeTree ORDER BY d AS SELECT number, 1 FROM numbers(10);

SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_plan_based = 1, parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;
SET query_plan_top_k_through_join = 1, query_plan_max_limit_for_top_k_optimization = 0;
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_algorithm = 'dpsub', query_plan_optimize_join_order_randomize = 0;

SELECT '-- the plan has a residual filter and a distributed read';
SELECT countIf(explain ILIKE '%Filter (Post Join Actions)%') > 0, countIf(explain ILIKE '%ReadFromParallelReplicas%') > 0
FROM
(
    EXPLAIN SELECT a, y FROM t_residual_left LEFT JOIN t_residual_right ON a = b INNER JOIN t_residual_dim ON d = x AND c = y ORDER BY a LIMIT 5
    SETTINGS explain_query_plan_default = 'legacy'
);

SELECT '-- LEFT JOIN';
SELECT a, y FROM t_residual_left LEFT JOIN t_residual_right ON a = b INNER JOIN t_residual_dim ON d = x AND c = y ORDER BY a LIMIT 5;

SELECT '-- RIGHT JOIN';
SELECT a, y FROM t_residual_right RIGHT JOIN t_residual_left ON a = b INNER JOIN t_residual_dim ON d = x AND c = y ORDER BY a LIMIT 5;

DROP TABLE t_residual_left;
DROP TABLE t_residual_right;
DROP TABLE t_residual_dim;
