-- A layout by a `PARTITION BY` component passes through an aggregation and through a `DISTINCT` whose keys contain the
-- columns of the component: such a step moves no row to another node. With `distributed_plan_use_partition_key_layout` a join
-- on the key above it needs no exchange, and all steps run in one fragment.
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
-- The same profile limits the rows and bytes of a `DISTINCT`, which keeps it on one node.
SET max_rows_in_distinct = 0;
SET max_bytes_in_distinct = 0;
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

DROP TABLE IF EXISTS t_coloc_through_events;
DROP TABLE IF EXISTS t_coloc_through_groups;

-- The cost of a read by partition value counts marks, so the tables pin their granularity.
CREATE TABLE t_coloc_through_events (key UInt64, tag UInt64, value UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(key) % 8 ORDER BY value SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_coloc_through_groups (id UInt64, weight UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(id) % 8 ORDER BY weight SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_coloc_through_events;
SYSTEM STOP MERGES t_coloc_through_groups;

-- The events have the keys 0 .. 1999, the groups have the keys 1000 .. 2999, two rows for each key.
INSERT INTO t_coloc_through_events SELECT number % 2000, number % 7, number FROM numbers(20000);
INSERT INTO t_coloc_through_groups SELECT number % 2000 + 1000, number % 11 FROM numbers(4000);

-- The hints claim big tables, so that a plan on 4 nodes is cheaper than a plan on one node.
SET param__internal_join_table_stat_hints = '{"t_coloc_through_events": {"cardinality": 1000000000, "avg_row_bytes": 32, "distinct_keys": {"key": 100000000, "tag": 100000000}}, "t_coloc_through_groups": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"id": 50000000}}}';
SET distributed_plan_use_partition_key_layout = 1;

SELECT '-- 1. join of two aggregations by the key';
EXPLAIN SELECT count(), sum(x.c), sum(y.s) FROM
    (SELECT key, count() AS c FROM t_coloc_through_events GROUP BY key) AS x
    INNER JOIN (SELECT id, sum(weight) AS s FROM t_coloc_through_groups GROUP BY id) AS y ON x.key = y.id;
SELECT count(), sum(x.c), sum(y.s) FROM
    (SELECT key, count() AS c FROM t_coloc_through_events GROUP BY key) AS x
    INNER JOIN (SELECT id, sum(weight) AS s FROM t_coloc_through_groups GROUP BY id) AS y ON x.key = y.id;
SELECT count(), sum(x.c), sum(y.s) FROM
    (SELECT key, count() AS c FROM t_coloc_through_events GROUP BY key) AS x
    INNER JOIN (SELECT id, sum(weight) AS s FROM t_coloc_through_groups GROUP BY id) AS y ON x.key = y.id
SETTINGS make_distributed_plan = 0;

SELECT '-- 2. LEFT join of a table with a DISTINCT of the key of another table';
EXPLAIN SELECT count(), sum(e.value), countIf(d.id != 0) FROM t_coloc_through_events AS e
    LEFT JOIN (SELECT DISTINCT id FROM t_coloc_through_groups) AS d ON e.key = d.id;
SELECT count(), sum(e.value), countIf(d.id != 0) FROM t_coloc_through_events AS e
    LEFT JOIN (SELECT DISTINCT id FROM t_coloc_through_groups) AS d ON e.key = d.id;
SELECT count(), sum(e.value), countIf(d.id != 0) FROM t_coloc_through_events AS e
    LEFT JOIN (SELECT DISTINCT id FROM t_coloc_through_groups) AS d ON e.key = d.id
SETTINGS make_distributed_plan = 0;

SELECT '-- 3. an aggregation by the key above an aggregation by the key and one more column';
EXPLAIN SELECT count(), sum(m), sum(n) FROM
    (SELECT key, max(c) AS m, count() AS n FROM (SELECT key, tag, count() AS c FROM t_coloc_through_events GROUP BY key, tag) GROUP BY key);
SELECT count(), sum(m), sum(n) FROM
    (SELECT key, max(c) AS m, count() AS n FROM (SELECT key, tag, count() AS c FROM t_coloc_through_events GROUP BY key, tag) GROUP BY key);
SELECT count(), sum(m), sum(n) FROM
    (SELECT key, max(c) AS m, count() AS n FROM (SELECT key, tag, count() AS c FROM t_coloc_through_events GROUP BY key, tag) GROUP BY key)
SETTINGS make_distributed_plan = 0;

SELECT '-- 4. the join compares a result of an aggregate function: not co-located';
EXPLAIN SELECT count(), sum(g.weight) FROM
    (SELECT key, count() + 1000 AS c FROM t_coloc_through_events GROUP BY key) AS x INNER JOIN t_coloc_through_groups AS g ON x.c = g.id;
SELECT count(), sum(g.weight) FROM
    (SELECT key, count() + 1000 AS c FROM t_coloc_through_events GROUP BY key) AS x INNER JOIN t_coloc_through_groups AS g ON x.c = g.id;
SELECT count(), sum(g.weight) FROM
    (SELECT key, count() + 1000 AS c FROM t_coloc_through_events GROUP BY key) AS x INNER JOIN t_coloc_through_groups AS g ON x.c = g.id
SETTINGS make_distributed_plan = 0;

SELECT '-- 5. the aggregation is not by the key: not co-located';
EXPLAIN SELECT count(), sum(x.c), sum(g.weight) FROM
    (SELECT tag + 1000 AS t, count() AS c FROM t_coloc_through_events GROUP BY tag) AS x INNER JOIN t_coloc_through_groups AS g ON x.t = g.id;
SELECT count(), sum(x.c), sum(g.weight) FROM
    (SELECT tag + 1000 AS t, count() AS c FROM t_coloc_through_events GROUP BY tag) AS x INNER JOIN t_coloc_through_groups AS g ON x.t = g.id;
SELECT count(), sum(x.c), sum(g.weight) FROM
    (SELECT tag + 1000 AS t, count() AS c FROM t_coloc_through_events GROUP BY tag) AS x INNER JOIN t_coloc_through_groups AS g ON x.t = g.id
SETTINGS make_distributed_plan = 0;

DROP TABLE t_coloc_through_events;
DROP TABLE t_coloc_through_groups;
