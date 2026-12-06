-- A distributed plan evaluates the outer input of a correlated subquery once: one stage writes it to files, and each
-- use reads the files. The results must be the same as without a distributed plan and as with a copy of the input
-- for each use.

DROP TABLE IF EXISTS t_outer;
DROP TABLE IF EXISTS t_inner;
DROP TABLE IF EXISTS t_empty;
CREATE TABLE t_outer (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_inner (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_empty (k Nullable(Int32), g Int32, v Int32) ENGINE = MergeTree ORDER BY tuple();
-- `NULL` keys and duplicate rows in the outer input.
INSERT INTO t_outer SELECT if(number % 7 = 0, NULL, number % 50), number % 5, number FROM numbers(1000);
INSERT INTO t_outer SELECT number % 50, number % 5, number FROM numbers(200);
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
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_join_runtime_filters = 1, max_execution_time = 60;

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

SELECT 'Fragments';
-- Pinned (randomized in CI): these settings change the plan shape. The hash table sizes of the earlier queries of this
-- test and the column statistics of the randomized table settings would change the join order.
EXPLAIN fragments = 1, description = 0
SELECT count(), sum(v) FROM t_outer o
WHERE EXISTS (SELECT 1 FROM t_inner i WHERE i.k = o.k AND i.g <> o.g)
    AND NOT EXISTS (SELECT 1 FROM t_inner i2 WHERE i2.k = o.k AND i2.v > o.v)
SETTINGS make_distributed_plan = 1, enable_cascades_optimizer = 1, distributed_plan_execute_locally = 1, distributed_plan_workers_num = 3,
    query_plan_optimize_join_order_randomize = 0, query_plan_convert_any_join_to_semi_or_anti_join = 1,
    query_plan_optimize_join_order_limit = 10, use_hash_table_stats_for_join_reordering = 0,
    enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 1000, use_statistics = 0,
    query_plan_merge_filter_into_join_condition = 1, query_plan_remove_unused_columns = 1;

DROP TABLE t_outer;
DROP TABLE t_inner;
DROP TABLE t_empty;
