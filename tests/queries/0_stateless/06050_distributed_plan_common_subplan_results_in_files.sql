-- A distributed plan evaluates the outer input of a correlated subquery once: one stage writes it to files, and each
-- use reads the files. The results must be the same as without a distributed plan and as with a copy of the input
-- for each use.

DROP TABLE IF EXISTS t_outer;
DROP TABLE IF EXISTS t_inner;
DROP TABLE IF EXISTS t_empty;
DROP TABLE IF EXISTS t_three;
CREATE TABLE t_outer (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_inner (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_empty (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
-- `NULL` keys and duplicate rows in the outer input.
INSERT INTO t_outer SELECT if(number % 7 = 0, NULL, number % 50), number % 5, number FROM numbers(1000);
INSERT INTO t_outer SELECT number % 50, number % 5, number FROM numbers(200);
CREATE TABLE t_three (k UInt32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_three VALUES (1), (2), (3);
INSERT INTO t_inner SELECT if(number % 11 = 0, NULL, number % 40), number % 3, number FROM numbers(500);

SET enable_analyzer = 1;
SET allow_experimental_correlated_subqueries = 1;
SET correlated_subqueries_use_in_memory_buffer = 1;
SET correlated_subqueries_default_join_kind = 'right';
SET enable_parallel_replicas = 0;
SET max_rows_to_group_by = 0;
SET explain_query_plan_default = 'legacy';

SELECT 'Shared result of EXISTS and NOT EXISTS';
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 0;
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1;
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 3;
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, correlated_subqueries_use_in_memory_buffer = 0;

SELECT 'A runtime filter built inside the shared part';
-- Pinned (randomized in CI): with another plan shape, no runtime filter is built in the stage that writes the files.
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_join_runtime_filters = 1, max_execution_time = 60,
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0, log_comment = '06050_runtime_filter',
    query_plan_optimize_join_order_randomize = 0, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_optimize_join_order_limit = 10, use_hash_table_stats_for_join_reordering = 0, use_statistics = 0,
    query_plan_merge_filter_into_join_condition = 1, query_plan_remove_unused_columns = 1;

SELECT 'Nested EXISTS and NOT EXISTS';
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND NOT EXISTS (SELECT 1 FROM t_outer o2 WHERE o2.k = i.k AND o2.g = i.g AND o2.v < i.v))
SETTINGS make_distributed_plan = 0;
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND NOT EXISTS (SELECT 1 FROM t_outer o2 WHERE o2.k = i.k AND o2.g = i.g AND o2.v < i.v))
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1;

SELECT 'Scalar subquery';
SELECT count(), sum(v), sum(m) FROM (SELECT v, (SELECT max(i.v) FROM t_inner i WHERE i.k = o.k) AS m FROM t_outer o)
SETTINGS make_distributed_plan = 0;
SELECT count(), sum(v), sum(m) FROM (SELECT v, (SELECT max(i.v) FROM t_inner i WHERE i.k = o.k) AS m FROM t_outer o)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1;

SELECT 'Empty outer input';
SELECT count() FROM t_empty o WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1;
SELECT count() FROM t_outer o WHERE NOT EXISTS (SELECT 1 FROM t_empty i WHERE i.k = o.k)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1;

SELECT 'Fallback to local execution';
-- `extremes` makes the distributed plan fall back to local execution after the planner made copies of the input.
-- Without the planner's decision in the plan, the local plan would read the buffer before it is written.
SELECT o.number, l.v FROM numbers(3) o LEFT JOIN LATERAL (SELECT max(i.number) AS v FROM numbers(2) i WHERE i.number < o.number) l ON true
ORDER BY o.number
SETTINGS enable_lateral_join = 1, make_distributed_plan = 1, enable_cascades_optimizer = 0, extremes = 1, join_algorithm = 'full_sorting_merge';

SELECT 'A sort-merge join with a shared input';
-- Only an input in memory needs a hash join. With a hash join, `max_rows_in_join` would stop these queries. The
-- second query falls back to local execution because of `extremes`, and then each use gets a copy of the input.
SELECT o.k, l.v FROM t_three AS o LEFT JOIN LATERAL (SELECT max(i.k) AS v FROM t_three AS i WHERE i.k < o.k) AS l ON true
ORDER BY o.k
SETTINGS enable_lateral_join = 1, make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1,
    distributed_plan_workers_num = 1, join_algorithm = 'full_sorting_merge', max_rows_in_join = 2;
SELECT o.k, l.v FROM t_three AS o LEFT JOIN LATERAL (SELECT max(i.k) AS v FROM t_three AS i WHERE i.k < o.k) AS l ON true
ORDER BY o.k
SETTINGS enable_lateral_join = 1, make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1,
    distributed_plan_workers_num = 1, join_algorithm = 'full_sorting_merge', max_rows_in_join = 2, extremes = 1;

SELECT 'Fallback to local execution with a hash join';
-- `values` makes the distributed plan fall back to local execution. With a hash join the planner made the plan for a
-- buffer in memory, so each use reads the buffer. A copy of the input is not possible: its read step cannot be cloned.
SELECT r.v, EXISTS (SELECT 1 FROM values('a Nullable(Int32)', (NULL), (1)) t WHERE isNotDistinctFrom(t.a, r.v))
FROM values('v Nullable(Int32)', (NULL), (1), (2)) r
ORDER BY r.v NULLS LAST
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, join_algorithm = 'hash';

SELECT 'Fragments';
-- Pinned (randomized in CI): these settings change the plan shape. The hash table sizes of the earlier queries of this
-- test and the column statistics of the randomized table settings would change the join order. In ClickHouse Cloud a
-- scan on shared storage becomes `ReadFromMergeTreeAtWorker` unless replicas are preferred over workers. The cost
-- values are pinned, so that a new calibration of the default costs does not change the plan.
SET param__internal_cascades_cost_config = '{"work_weight":1,"exchange_fixed_overhead":3000,"network_weight":1,"sequential_weight":32,"row_cost":1,"hash_table_build_factor":2,"filter_column_read_weight":0,"task_start_overhead":0}';
EXPLAIN fragments = 1, description = 0
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 3,
    query_plan_optimize_join_order_randomize = 0, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_optimize_join_order_limit = 10, use_hash_table_stats_for_join_reordering = 0,
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 1000, use_statistics = 0,
    query_plan_merge_filter_into_join_condition = 1, query_plan_remove_unused_columns = 1,
    distributed_plan_prefer_replicas_over_workers = 1;

SYSTEM FLUSH LOGS query_log;

-- The runtime filters were merged in their own tasks, which read from the stage that writes the shared result.
SELECT 'A merge task of a runtime filter ran';
SELECT countIf(tasks.query LIKE 'rf_merge_%') > 0
FROM system.query_log AS tasks
WHERE tasks.type = 'QueryFinish' AND tasks.event_date >= yesterday()
    AND tasks.initial_query_id IN
    (
        SELECT query_id FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '06050_runtime_filter'
            AND current_database = currentDatabase() AND event_date >= yesterday()
    );

DROP TABLE t_outer;
DROP TABLE t_inner;
DROP TABLE t_empty;
DROP TABLE t_three;
