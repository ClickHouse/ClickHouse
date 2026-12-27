-- The parameters `task_start_overhead` and `row_cost` of the Cascades cost config.
-- Each case compares two configs for the same query. The costs differ by a factor of 5 or more, so the choice
-- between the plan with one task and the distributed plan does not depend on small changes of the cost model.

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
SET param__internal_cascades_cluster_node_count = 2;

DROP TABLE IF EXISTS t_cost_parameters;
CREATE TABLE t_cost_parameters (k UInt64, s String) ENGINE = MergeTree ORDER BY k
    SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
-- 20000 rows of 1000 bytes: the read of `s` is about 20 MB, and the aggregation has 20000 input rows.
INSERT INTO t_cost_parameters SELECT number, leftPad(toString(number), 1000, 'a') FROM numbers(20000);

SELECT 'no fixed cost: the read is divided between two nodes';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 0, "task_start_overhead": 0}';
EXPLAIN SELECT max(s) FROM t_cost_parameters;

SELECT 'a large cost for the start of each task: one task';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 0, "task_start_overhead": 10000000}';
EXPLAIN SELECT max(s) FROM t_cost_parameters;

-- The fixed cost of the exchange is in sequential rows, so it grows with `row_cost`, and the bytes of the read do not.
SELECT 'row_cost 1: the bytes of the read are larger than the fixed cost of the exchange';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1}';
EXPLAIN SELECT max(s) FROM t_cost_parameters;

SELECT 'row_cost 1000: the fixed cost of the exchange is larger than the bytes of the read';
SET param__internal_cascades_cost_config = '{"exchange_fixed_overhead": 30000, "row_cost": 1000}';
EXPLAIN SELECT max(s) FROM t_cost_parameters;

SELECT 'negative values are not accepted';
SET param__internal_cascades_cost_config = '{"row_cost": -1}';
EXPLAIN SELECT max(s) FROM t_cost_parameters; -- { serverError BAD_ARGUMENTS }
SET param__internal_cascades_cost_config = '{"task_start_overhead": -1}';
EXPLAIN SELECT max(s) FROM t_cost_parameters; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_cost_parameters;
