-- Duplicate matches expose the choice of build row for `LEFT SEMI` and probe row for `RIGHT SEMI`.
-- Check the plan directly so the test does not depend on thread scheduling.
SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET enable_cascades_optimizer = 0, make_distributed_plan = 0;
SET distributed_plan_execute_locally = 1, max_rows_to_group_by = 0;
SET join_algorithm = 'hash', enable_join_runtime_filters = 0, cascades_aggregation_pushdown = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET param__internal_cascades_cluster_node_count = 4;
SET param__internal_cascades_cost_config = '{"sequential_weight":32,"network_weight":1,"exchange_fixed_overhead":1,"work_weight":1}';

DROP TABLE IF EXISTS semi_fact;
DROP TABLE IF EXISTS semi_keys;
DROP TABLE IF EXISTS semi_values;
CREATE TABLE semi_fact (k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE semi_keys (k UInt32, d UInt32) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
CREATE TABLE semi_values (d UInt32, v UInt32) ENGINE = MergeTree ORDER BY d SETTINGS auto_statistics_types = '';
INSERT INTO semi_fact SELECT number % 1000, number FROM numbers(10000);
INSERT INTO semi_keys SELECT number, number FROM numbers(1000);
INSERT INTO semi_values SELECT number % 100, number FROM numbers(200);

-- Make the dimension join the broadcast side. Enable Cascades only inside `EXPLAIN`.
SET param__internal_join_table_stat_hints = '{
    "semi_fact": {"cardinality": 100000000, "distinct_keys": {"k": 1000}},
    "semi_keys": {"cardinality": 1000, "distinct_keys": {"k": 1000, "d": 1000}},
    "semi_values": {"cardinality": 200, "distinct_keys": {"d": 100, "v": 200}}
}';

SELECT 'LEFT SEMI', countIf(explain LIKE '%(Replicated %'), countIf(explain LIKE '%BroadcastExchange%')
FROM
(
    EXPLAIN PLAN
    SELECT dims.v, sum(f.x)
    FROM semi_fact AS f
    INNER JOIN (SELECT k, v FROM semi_keys LEFT SEMI JOIN semi_values USING (d)) AS dims ON f.k = dims.k
    GROUP BY dims.v
    SETTINGS enable_cascades_optimizer = 1, make_distributed_plan = 1
);

SELECT 'RIGHT SEMI', countIf(explain LIKE '%(Replicated %'), countIf(explain LIKE '%BroadcastExchange%')
FROM
(
    EXPLAIN PLAN
    SELECT dims.v, sum(f.x)
    FROM semi_fact AS f
    INNER JOIN (SELECT k, v FROM semi_values RIGHT SEMI JOIN semi_keys USING (d)) AS dims ON f.k = dims.k
    GROUP BY dims.v
    SETTINGS enable_cascades_optimizer = 1, make_distributed_plan = 1
);

SELECT 'INNER ALL', countIf(explain LIKE '%(Replicated %'), countIf(explain LIKE '%BroadcastExchange%')
FROM
(
    EXPLAIN PLAN
    SELECT dims.v, sum(f.x)
    FROM semi_fact AS f
    INNER JOIN (SELECT k, v FROM semi_keys INNER ALL JOIN semi_values USING (d)) AS dims ON f.k = dims.k
    WHERE dims.v != 0
    GROUP BY dims.v
    SETTINGS enable_cascades_optimizer = 1, make_distributed_plan = 1
);

DROP TABLE semi_fact;
DROP TABLE semi_keys;
DROP TABLE semi_values;
