-- A broadcast join keeps every row of its left input on its node, so it also keeps the layout of a partitioned read.
-- A join with a small table below an aggregation or below a co-located join then needs no exchange of the big table.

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

DROP TABLE IF EXISTS t_star_facts;
DROP TABLE IF EXISTS t_star_groups;
DROP TABLE IF EXISTS t_star_dimension;

-- The cost of a read by partition value counts marks, so the tables pin their granularity.
CREATE TABLE t_star_facts (key UInt64, tag UInt32, value UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(key) % 8 ORDER BY value SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_star_groups (key UInt64, owner UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(key) % 8 ORDER BY owner SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_star_dimension (id UInt32, name String)
ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_star_facts;
SYSTEM STOP MERGES t_star_groups;
SYSTEM STOP MERGES t_star_dimension;

INSERT INTO t_star_facts SELECT number % 2000, number % 10, number FROM numbers(20000);
INSERT INTO t_star_groups SELECT number, number % 7 FROM numbers(2000);
INSERT INTO t_star_dimension SELECT number, toString(number) FROM numbers(8);

-- The hints claim big tables, so that a plan on 4 nodes is cheaper than a plan on one node.
SET param__internal_join_table_stat_hints = '{"t_star_facts": {"cardinality": 1000000000, "avg_row_bytes": 24, "distinct_keys": {"key": 100000000, "tag": 10}}, "t_star_groups": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"key": 100000000}}, "t_star_dimension": {"cardinality": 10, "avg_row_bytes": 12, "distinct_keys": {"id": 10, "name": 10}}}';
SET distributed_plan_use_partition_key_layout = 1;

SELECT '-- 1. a join with a small table, then GROUP BY the key of the big table';
EXPLAIN SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k);
SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k);
SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 2. the same with a LEFT join';
EXPLAIN SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f LEFT JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k);
SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f LEFT JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k);
SELECT count(), sum(c), sum(n) FROM (SELECT f.key AS k, count() AS c, uniqExact(d.name) AS n FROM t_star_facts AS f LEFT JOIN t_star_dimension AS d ON f.tag = d.id GROUP BY k) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 3. a join with a small table, then a join of the big tables';
EXPLAIN SELECT count(), sum(f.value), sum(g.owner), max(d.name) FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id INNER JOIN t_star_groups AS g ON f.key = g.key;
SELECT count(), sum(f.value), sum(g.owner), max(d.name) FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id INNER JOIN t_star_groups AS g ON f.key = g.key;
SELECT count(), sum(f.value), sum(g.owner), max(d.name) FROM t_star_facts AS f INNER JOIN t_star_dimension AS d ON f.tag = d.id INNER JOIN t_star_groups AS g ON f.key = g.key SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

DROP TABLE t_star_facts;
DROP TABLE t_star_groups;
DROP TABLE t_star_dimension;
