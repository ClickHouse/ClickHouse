-- The rows of a read by partition value stay on their nodes, so the operators above it have the same uneven rows. If one
-- node has most of them, a join or an aggregation without an exchange runs mostly on that node. The optimizer must see
-- this in the cost and divide the rows again, and it must keep the co-located plan when the partitions are equal.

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

DROP TABLE IF EXISTS t_uneven_left;
DROP TABLE IF EXISTS t_uneven_right;
DROP TABLE IF EXISTS t_uneven_month_left;
DROP TABLE IF EXISTS t_uneven_month_right;

-- The cost of a read by partition value counts marks, so the tables pin their granularity.
CREATE TABLE t_uneven_left (date Date, id UInt64, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY id
SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_uneven_right (date Date, id UInt64, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY id
SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_uneven_month_left (date Date, id UInt64, v UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY id
SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';
CREATE TABLE t_uneven_month_right (date Date, id UInt64, w UInt64) ENGINE = MergeTree PARTITION BY toYYYYMM(date) ORDER BY id
SETTINGS auto_statistics_types = '', index_granularity = 128, index_granularity_bytes = '10Mi';

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_uneven_left;
SYSTEM STOP MERGES t_uneven_right;
SYSTEM STOP MERGES t_uneven_month_left;
SYSTEM STOP MERGES t_uneven_month_right;

-- Eight months with equal rows: two months for each of the 4 nodes.
INSERT INTO t_uneven_left SELECT addMonths(toDate('2026-01-01'), number % 8) + number % 28, number, number FROM numbers(56000);
INSERT INTO t_uneven_right SELECT addMonths(toDate('2026-01-01'), number % 8) + number % 28, number, number FROM numbers(56000);
-- The same months, but March has 9 of 10 rows.
INSERT INTO t_uneven_month_left SELECT addMonths(toDate('2026-01-01'), if(number % 10 = 0, intDiv(number, 10) % 8, 2)) + number % 28, number, number FROM numbers(56000);
INSERT INTO t_uneven_month_right SELECT addMonths(toDate('2026-01-01'), if(number % 10 = 0, intDiv(number, 10) % 8, 2)) + number % 28, number, number FROM numbers(56000);

-- The hints claim big tables, so that a plan on 4 nodes is cheaper than a plan on one node.
SET param__internal_join_table_stat_hints = '{"t_uneven_left": {"cardinality": 1000000000, "avg_row_bytes": 24, "distinct_keys": {"date": 100000, "id": 1000000000}}, "t_uneven_right": {"cardinality": 800000000, "avg_row_bytes": 24, "distinct_keys": {"date": 100000, "id": 800000000}}, "t_uneven_month_left": {"cardinality": 1000000000, "avg_row_bytes": 24, "distinct_keys": {"date": 100000, "id": 1000000000}}, "t_uneven_month_right": {"cardinality": 800000000, "avg_row_bytes": 24, "distinct_keys": {"date": 100000, "id": 800000000}}}';
SET distributed_plan_use_partition_key_layout = 1;

SELECT '-- 1. equal partitions: the join is co-located';
EXPLAIN SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id;
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id;
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 2. a filter leaves one month, which one node would read: the join has shuffles';
EXPLAIN SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id WHERE l.date BETWEEN '2026-03-01' AND '2026-03-31' AND r.date BETWEEN '2026-03-01' AND '2026-03-31';
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id WHERE l.date BETWEEN '2026-03-01' AND '2026-03-31' AND r.date BETWEEN '2026-03-01' AND '2026-03-31';
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_left AS l INNER JOIN t_uneven_right AS r ON l.date = r.date AND l.id = r.id WHERE l.date BETWEEN '2026-03-01' AND '2026-03-31' AND r.date BETWEEN '2026-03-01' AND '2026-03-31' SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 3. one month has most rows: the join has shuffles';
EXPLAIN SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_month_left AS l INNER JOIN t_uneven_month_right AS r ON l.date = r.date AND l.id = r.id;
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_month_left AS l INNER JOIN t_uneven_month_right AS r ON l.date = r.date AND l.id = r.id;
SELECT count(), sum(l.v), sum(r.w) FROM t_uneven_month_left AS l INNER JOIN t_uneven_month_right AS r ON l.date = r.date AND l.id = r.id SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 4. GROUP BY with equal partitions: no shuffle';
EXPLAIN SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_left GROUP BY date, id);
SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_left GROUP BY date, id);
SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_left GROUP BY date, id) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 5. GROUP BY with one large month: a shuffle';
EXPLAIN SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_month_left GROUP BY date, id);
SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_month_left GROUP BY date, id);
SELECT count(), sum(c), sum(s) FROM (SELECT date, id, count() AS c, sum(v) AS s FROM t_uneven_month_left GROUP BY date, id) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

DROP TABLE t_uneven_left;
DROP TABLE t_uneven_right;
DROP TABLE t_uneven_month_left;
DROP TABLE t_uneven_month_right;
