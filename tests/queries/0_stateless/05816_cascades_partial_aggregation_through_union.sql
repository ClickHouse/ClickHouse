DROP TABLE IF EXISTS t_union_agg_left;
DROP TABLE IF EXISTS t_union_agg_right;
DROP TABLE IF EXISTS t_union_agg_unique;

CREATE TABLE t_union_agg_left (left_key UInt32, left_value Nullable(Int64)) ENGINE = MergeTree ORDER BY left_key SETTINGS index_granularity = 8192, auto_statistics_types = '';
CREATE TABLE t_union_agg_right (right_key UInt32, right_value Nullable(Int64)) ENGINE = MergeTree ORDER BY right_key SETTINGS index_granularity = 8192, auto_statistics_types = '';
CREATE TABLE t_union_agg_unique (unique_key UInt32, unique_value Int64) ENGINE = MergeTree ORDER BY unique_key SETTINGS index_granularity = 8192, auto_statistics_types = '';
INSERT INTO t_union_agg_left SELECT number % 10, if(number % 1000 = 0, NULL, number) FROM numbers(1000000);
INSERT INTO t_union_agg_right SELECT 5 + number % 10, -toInt64(number) FROM numbers(1000000);
INSERT INTO t_union_agg_unique SELECT number, number FROM numbers(1000000);
-- A merge between planning and the worker read would invalidate the planned part names.
SYSTEM STOP MERGES t_union_agg_left;
SYSTEM STOP MERGES t_union_agg_right;
SYSTEM STOP MERGES t_union_agg_unique;

SET explain_query_plan_default = 'legacy';
SET make_distributed_plan = 1;
SET enable_cascades_optimizer = 1;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET enable_parallel_replicas = 0;
SET automatic_parallel_replicas_mode = 0;
SET max_rows_to_group_by = 0;
SET distributed_plan_partial_aggregation_before_shuffle = 1;
SET distributed_plan_force_shuffle_aggregation = 0;
SET cascades_aggregation_pushdown = 0;
SET enable_join_runtime_filters = 0;
SET query_plan_lift_up_union = 1;
SET max_threads = 2;
SET max_threads_min_free_memory_per_thread = 0;
SET param__internal_cascades_cluster_node_count = 4;
-- The expected plans depend on the cost model, so the test sets its values.
SET param__internal_cascades_cost_config = '{"row_cost":1,"network_weight":1,"hash_table_build_factor":2,"filter_column_read_weight":0,"exchange_fixed_overhead":3000,"task_start_overhead":0}';
-- The tables stand in for large ones. Without distinct counts the group count stays unknown,
-- so the aggregation above the union partially aggregates on every node and shuffles the states.
-- A million real rows is small enough that a single node wins that comparison.
SET param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12}, "t_union_agg_unique": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"unique_key": 1000000000}}}';

SELECT '-- the union runs on every node, so the aggregation over it is split into partial and merge';
EXPLAIN SELECT key, sum(value) FROM
(
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
    UNION ALL
    SELECT right_key AS key, right_value AS value FROM t_union_agg_right
)
GROUP BY key ORDER BY key;
SELECT key, sum(value) FROM
(
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
    UNION ALL
    SELECT right_key AS key, right_value AS value FROM t_union_agg_right
)
GROUP BY key ORDER BY key;

SELECT '-- overlapping keys, NULL values and several aggregates';
EXPLAIN SELECT key, sum(value), count(value), min(value), max(value), uniqExact(value) FROM
(
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
    UNION ALL
    SELECT right_key AS key, right_value AS value FROM t_union_agg_right
)
GROUP BY key ORDER BY key
SETTINGS param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';
SELECT key, sum(value), count(value), min(value), max(value), uniqExact(value) FROM
(
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
    UNION ALL
    SELECT right_key AS key, right_value AS value FROM t_union_agg_right
)
GROUP BY key ORDER BY key
SETTINGS param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';

SELECT '-- partial states in bucket order reach a memory-efficient merge one stream per node';
EXPLAIN SELECT count(), sum(s), sum(c) FROM
(
    SELECT key, sum(value) AS s, count() AS c FROM
    (
        SELECT left_key AS key, left_value AS value FROM t_union_agg_left
        UNION ALL
        SELECT right_key AS key, right_value AS value FROM t_union_agg_right
    )
    GROUP BY key
)
SETTINGS distributed_aggregation_memory_efficient = 1, distributed_plan_partial_aggregation_before_shuffle = 0,
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';
SELECT count(), sum(s), sum(c) FROM
(
    SELECT key, sum(value) AS s, count() AS c FROM
    (
        SELECT left_key AS key, left_value AS value FROM t_union_agg_left
        UNION ALL
        SELECT right_key AS key, right_value AS value FROM t_union_agg_right
    )
    GROUP BY key
)
SETTINGS distributed_aggregation_memory_efficient = 1, distributed_plan_partial_aggregation_before_shuffle = 0,
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';

SELECT '-- UNION DISTINCT';
EXPLAIN SELECT count(), sum(key) FROM
(
    SELECT left_key AS key FROM t_union_agg_left
    UNION DISTINCT
    SELECT right_key AS key FROM t_union_agg_right
)
SETTINGS param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';
SELECT count(), sum(key) FROM
(
    SELECT left_key AS key FROM t_union_agg_left
    UNION DISTINCT
    SELECT right_key AS key FROM t_union_agg_right
)
SETTINGS param__internal_join_table_stat_hints = '{"t_union_agg_left": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"left_key": 10}}, "t_union_agg_right": {"cardinality": 1000000000, "avg_row_bytes": 12, "distinct_keys": {"right_key": 10}}}';

SELECT '-- the union counts the rows of every branch: a high-NDV branch keeps the same plan on either side';
EXPLAIN SELECT key, sum(value) FROM
(
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
    UNION ALL
    SELECT unique_key AS key, unique_value AS value FROM t_union_agg_unique
)
GROUP BY key;
EXPLAIN SELECT key, sum(value) FROM
(
    SELECT unique_key AS key, unique_value AS value FROM t_union_agg_unique
    UNION ALL
    SELECT left_key AS key, left_value AS value FROM t_union_agg_left
)
GROUP BY key;

DROP TABLE t_union_agg_left;
DROP TABLE t_union_agg_right;
DROP TABLE t_union_agg_unique;
