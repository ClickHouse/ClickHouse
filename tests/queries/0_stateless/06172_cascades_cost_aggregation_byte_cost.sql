-- The parameters `aggregation_input_byte_cost` and `aggregation_output_byte_cost` of the Cascades cost config.
-- By default an aggregation is priced by its row counts. The plan is then small, and the fixed cost of the
-- exchange keeps it in one task. With a cost for each input byte the aggregation is most of the work, and the
-- distributed plan halves it on each node.

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
SET param__internal_cascades_cluster_node_count = 2;

DROP TABLE IF EXISTS t_cost_aggregation_bytes;
CREATE TABLE t_cost_aggregation_bytes (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_cost_aggregation_bytes SELECT number, repeat('a', 1000) FROM numbers(20000);

SELECT 'an aggregation priced by rows';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000}';
EXPLAIN SELECT k % 10 AS g, count() FROM t_cost_aggregation_bytes GROUP BY g;

SELECT 'an aggregation priced by input bytes';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "aggregation_input_byte_cost": 100000}';
EXPLAIN SELECT k % 10 AS g, count() FROM t_cost_aggregation_bytes GROUP BY g;

SELECT 'negative values are not accepted';
SET param__internal_cascades_cost_config = '{"aggregation_input_byte_cost": -1}';
EXPLAIN SELECT k % 10 AS g, count() FROM t_cost_aggregation_bytes GROUP BY g; -- { serverError BAD_ARGUMENTS }
SET param__internal_cascades_cost_config = '{"aggregation_output_byte_cost": -1}';
EXPLAIN SELECT k % 10 AS g, count() FROM t_cost_aggregation_bytes GROUP BY g; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_cost_aggregation_bytes;
