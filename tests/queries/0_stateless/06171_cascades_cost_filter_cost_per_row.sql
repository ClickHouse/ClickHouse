-- The parameter `filter_cost_per_row` of the Cascades cost config.
-- The filter stays a separate step (it is not moved to `PREWHERE`), and it reads only the narrow column `k`.
-- With the default cost of a filter the plan is small, and the fixed cost of the exchange keeps it in one task.
-- With a high cost for each row the filter is most of the work, and the distributed plan halves it on each node.

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
-- The filter must be a step of its own.
SET optimize_move_to_prewhere = 0;
SET query_plan_optimize_prewhere = 0;
SET param__internal_cascades_cluster_node_count = 2;

DROP TABLE IF EXISTS t_cost_filter_step;
CREATE TABLE t_cost_filter_step (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi',
             min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_cost_filter_step SELECT number, repeat('a', 1000) FROM numbers(20000);

SELECT 'default cost of a filter row';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000}';
EXPLAIN SELECT count() FROM t_cost_filter_step WHERE k % 3 = 1;

SELECT 'high cost of a filter row';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "filter_cost_per_row": 10000}';
EXPLAIN SELECT count() FROM t_cost_filter_step WHERE k % 3 = 1;

SELECT 'a negative value is not accepted';
SET param__internal_cascades_cost_config = '{"filter_cost_per_row": -1}';
EXPLAIN SELECT count() FROM t_cost_filter_step WHERE k % 3 = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_cost_filter_step;
