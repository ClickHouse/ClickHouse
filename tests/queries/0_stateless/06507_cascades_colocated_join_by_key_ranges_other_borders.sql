-- Joins by key ranges (`distributed_plan_use_primary_key_range_layout`) where the borders come from one table only.
-- A table with no selected parts gets an empty range for each node, and the join needs no exchange. In the last cases an
-- aggregation above the join requires the borders of one table from both, and the read of the other table must refuse them.
-- Each query runs with the distributed plan and with the plan of one node: the results must be equal.

SET explain_query_plan_default = 'legacy';
SET enable_cascades_optimizer = 1;
SET make_distributed_plan = 1;
SET distributed_plan_execute_locally = 1;
SET distributed_plan_fallback_to_local_execution = 0;
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;
-- The Fast test profile sets a non-zero max_rows_to_group_by, which keeps aggregations local.
SET max_rows_to_group_by = 0;
SET use_statistics = 0;
-- The test pins full EXPLAIN outputs, so the randomized settings that shape these plans are pinned.
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'greedy';
SET optimize_move_to_prewhere = 1;
SET query_plan_merge_filters = 1;
SET query_plan_merge_filter_into_join_condition = 1;
SET query_plan_remove_unused_columns = 1;
SET enable_join_transitive_predicates = 1;
SET optimize_aggregation_in_order = 0;
SET distributed_plan_partial_aggregation_before_shuffle = 1;
SET distributed_plan_force_shuffle_aggregation = 0;
SET cascades_aggregation_pushdown = 0;
SET param__internal_cascades_cluster_node_count = 4;

-- The test joins an ascending key with a descending one.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_range_other_a;
DROP TABLE IF EXISTS t_range_other_b;
DROP TABLE IF EXISTS t_range_other_final;
DROP TABLE IF EXISTS t_range_other_desc;

CREATE TABLE t_range_other_a (key UInt64, value UInt64)
ENGINE = MergeTree ORDER BY key SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_range_other_b (key UInt64, value UInt64)
ENGINE = MergeTree ORDER BY key SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_range_other_final (key UInt64, value UInt64)
ENGINE = ReplacingMergeTree ORDER BY key SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_range_other_desc (key UInt64, value UInt64)
ENGINE = MergeTree ORDER BY (key DESC) SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi', allow_experimental_reverse_key = 1;

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_range_other_a;
SYSTEM STOP MERGES t_range_other_b;
SYSTEM STOP MERGES t_range_other_final;
SYSTEM STOP MERGES t_range_other_desc;

-- The tables have different borders.
INSERT INTO t_range_other_a SELECT number, number FROM numbers(8000);
INSERT INTO t_range_other_b SELECT number + 2000, number % 100 FROM numbers(5000);
INSERT INTO t_range_other_b SELECT number + 4000, number % 100 FROM numbers(5000);
INSERT INTO t_range_other_final SELECT number, number FROM numbers(8000);
INSERT INTO t_range_other_final SELECT number + 1000, number FROM numbers(8000);
INSERT INTO t_range_other_desc SELECT number, number FROM numbers(8000);

SET param__internal_join_table_stat_hints = '{"t_range_other_a": {"cardinality": 1000000000, "avg_row_bytes": 32, "distinct_keys": {"key": 50000000}}, "t_range_other_b": {"cardinality": 50000000, "avg_row_bytes": 32, "distinct_keys": {"key": 50000000}}, "t_range_other_final": {"cardinality": 1000000000, "avg_row_bytes": 32, "distinct_keys": {"key": 50000000}}, "t_range_other_desc": {"cardinality": 1000000000, "avg_row_bytes": 32, "distinct_keys": {"key": 50000000}}}';
SET distributed_plan_use_primary_key_range_layout = 1;

SELECT '-- 1. the filter selects no parts of the left table';
EXPLAIN SELECT count(), sum(b.value), countIf(a.key = 0)
FROM (SELECT key, value FROM t_range_other_a WHERE key > 1000000) AS a RIGHT JOIN t_range_other_b AS b ON a.key = b.key;
SELECT count(), sum(b.value), countIf(a.key = 0)
FROM (SELECT key, value FROM t_range_other_a WHERE key > 1000000) AS a RIGHT JOIN t_range_other_b AS b ON a.key = b.key;
SELECT count(), sum(b.value), countIf(a.key = 0)
FROM (SELECT key, value FROM t_range_other_a WHERE key > 1000000) AS a RIGHT JOIN t_range_other_b AS b ON a.key = b.key
SETTINGS make_distributed_plan = 0;

SELECT '-- 2. the filter selects no parts of the right table';
EXPLAIN SELECT count(), sum(a.value), sum(b.value)
FROM t_range_other_a AS a FULL JOIN (SELECT key, value FROM t_range_other_b WHERE key > 1000000) AS b ON a.key = b.key;
SELECT count(), sum(a.value), sum(b.value)
FROM t_range_other_a AS a FULL JOIN (SELECT key, value FROM t_range_other_b WHERE key > 1000000) AS b ON a.key = b.key;
SELECT count(), sum(a.value), sum(b.value)
FROM t_range_other_a AS a FULL JOIN (SELECT key, value FROM t_range_other_b WHERE key > 1000000) AS b ON a.key = b.key
SETTINGS make_distributed_plan = 0;

SELECT '-- 3. a read with FINAL refuses the borders of the other table';
EXPLAIN SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_final AS a FINAL INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
);
SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_final AS a FINAL INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
);
SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_final AS a FINAL INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
)
SETTINGS make_distributed_plan = 0;

SELECT '-- 4. a table with a descending key and a table with an ascending key refuse the borders of each other';
EXPLAIN SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_desc AS a INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
);
SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_desc AS a INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
);
SELECT count(), sum(cnt), sum(key), sum(s) FROM
(
    SELECT b.key AS key, count() AS cnt, sum(a.value) AS s FROM t_range_other_desc AS a INNER JOIN t_range_other_b AS b ON a.key = b.key GROUP BY b.key
)
SETTINGS make_distributed_plan = 0;

DROP TABLE t_range_other_a;
DROP TABLE t_range_other_b;
DROP TABLE t_range_other_final;
DROP TABLE t_range_other_desc;
