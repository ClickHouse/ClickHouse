-- Rows that are not in the partition which the current partition key gives for them. `ALTER` of the time zone of a column
-- and a merge can change the value of the key, and the rows stay in their old partition. The parts of equal keys are then
-- on different nodes, so `distributed_plan_use_partition_key_layout` must not be used for such a table.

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

DROP TABLE IF EXISTS t_moved_zone_left;
DROP TABLE IF EXISTS t_moved_zone_right;
DROP TABLE IF EXISTS t_moved_zone_hash_left;
DROP TABLE IF EXISTS t_moved_zone_hash_right;
DROP TABLE IF EXISTS t_moved_aggregate;
DROP TABLE IF EXISTS t_moved_ttl;
DROP TABLE IF EXISTS t_moved_ttl_inside;
DROP TABLE IF EXISTS t_moved_ttl_two_columns;

-- The cost of a read by partition value counts marks, so the tables pin their granularity.
CREATE TABLE t_moved_zone_left (ts DateTime('UTC'), v UInt64)
ENGINE = MergeTree PARTITION BY toDate(ts) ORDER BY v SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_zone_right (ts DateTime('Asia/Tokyo'), w UInt64)
ENGINE = MergeTree PARTITION BY toDate(ts) ORDER BY w SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_zone_hash_left (ts DateTime('UTC'), v UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(toDate(ts)) % 8 ORDER BY v SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_zone_hash_right (ts DateTime('Asia/Tokyo'), w UInt64)
ENGINE = MergeTree PARTITION BY cityHash64(toDate(ts)) % 8 ORDER BY w SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_aggregate (id UInt64, v SimpleAggregateFunction(sum, UInt64))
ENGINE = AggregatingMergeTree PARTITION BY v % 8 ORDER BY id SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_ttl (id UInt64, ts DateTime('UTC'), v UInt64)
ENGINE = MergeTree PARTITION BY v % 8 ORDER BY id TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(v) SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_ttl_inside (id UInt64, ts DateTime('UTC'), v UInt64)
ENGINE = MergeTree PARTITION BY v % 8 ORDER BY id TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(v) SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';
CREATE TABLE t_moved_ttl_two_columns (id UInt64, ts DateTime('UTC'), v UInt64, w UInt64)
ENGINE = MergeTree PARTITION BY v % w ORDER BY id TTL ts + INTERVAL 1 DAY GROUP BY id SET v = sum(v), w = max(w) SETTINGS auto_statistics_types = '', index_granularity = 8192, index_granularity_bytes = '10Mi';

-- In UTC the hour 20 is in the same day, in Tokyo it is in the next day. The hours 1 and 10 are in the same day in both.
-- They are the first and the last rows of each partition by the hash, so the minmax index of its part looks correct.
INSERT INTO t_moved_zone_left SELECT toDateTime('2026-01-01 20:00:00', 'UTC') + number % 8 * 86400, number FROM numbers(4000);
INSERT INTO t_moved_zone_hash_left
SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number % 64 * 86400 + multiIf(number < 640, 3600, number >= 4480, 36000, 72000), number FROM numbers(5120);
ALTER TABLE t_moved_zone_left MODIFY COLUMN ts DateTime('Asia/Tokyo');
ALTER TABLE t_moved_zone_hash_left MODIFY COLUMN ts DateTime('Asia/Tokyo');
INSERT INTO t_moved_zone_right SELECT DISTINCT ts, 1 FROM t_moved_zone_left;
INSERT INTO t_moved_zone_hash_right SELECT DISTINCT ts, 1 FROM t_moved_zone_hash_left;

-- The merge adds the two values of each `id`. The result `2 * p + 8 * n` of partition `p` also exists in partition `p + 4`.
INSERT INTO t_moved_aggregate SELECT number, number % 64 FROM numbers(4096);
INSERT INTO t_moved_aggregate SELECT number, number % 8 FROM numbers(4096);
OPTIMIZE TABLE t_moved_aggregate FINAL;
INSERT INTO t_moved_ttl SELECT number, '2000-01-01 00:00:00', number % 64 FROM numbers(4096) SETTINGS optimize_on_insert = 0;
INSERT INTO t_moved_ttl SELECT number, '2000-01-01 00:00:00', number % 8 FROM numbers(4096) SETTINGS optimize_on_insert = 0;
OPTIMIZE TABLE t_moved_ttl FINAL;
-- The merge gives 10 in partition 1, where the smallest and the largest value stay 1 and 17. The value 10 also exists in partition 2.
INSERT INTO t_moved_ttl_inside SETTINGS optimize_on_insert = 0 VALUES (1, '2000-01-01', 1), (2, '2000-01-01', 1), (2, '2000-01-01', 9), (3, '2000-01-01', 17), (4, '2000-01-01', 10);
OPTIMIZE TABLE t_moved_ttl_inside FINAL;
INSERT INTO t_moved_ttl_two_columns SETTINGS optimize_on_insert = 0 VALUES (1, '2000-01-01', 1, 8), (2, '2000-01-01', 1, 8), (2, '2000-01-01', 9, 8), (3, '2000-01-01', 17, 8), (4, '2000-01-01', 10, 8);
OPTIMIZE TABLE t_moved_ttl_two_columns FINAL;

-- A merge between planning and the read of a task would invalidate the planned part names.
SYSTEM STOP MERGES t_moved_zone_left;
SYSTEM STOP MERGES t_moved_zone_right;
SYSTEM STOP MERGES t_moved_zone_hash_left;
SYSTEM STOP MERGES t_moved_zone_hash_right;
SYSTEM STOP MERGES t_moved_aggregate;
SYSTEM STOP MERGES t_moved_ttl;
SYSTEM STOP MERGES t_moved_ttl_inside;
SYSTEM STOP MERGES t_moved_ttl_two_columns;

-- The hints claim big tables, so that a plan on 4 nodes is cheaper than a plan on one node.
SET param__internal_join_table_stat_hints = '{"t_moved_zone_left": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"ts": 100000000}}, "t_moved_zone_right": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"ts": 100000000}}, "t_moved_zone_hash_left": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"ts": 100000000}}, "t_moved_zone_hash_right": {"cardinality": 100000000, "avg_row_bytes": 16, "distinct_keys": {"ts": 100000000}}, "t_moved_aggregate": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"v": 100000000}}, "t_moved_ttl": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"v": 100000000}}, "t_moved_ttl_inside": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"v": 100000000}}, "t_moved_ttl_two_columns": {"cardinality": 1000000000, "avg_row_bytes": 16, "distinct_keys": {"v": 100000000, "w": 100000000}}}';
SET distributed_plan_use_partition_key_layout = 1;

SELECT '-- 1. join by the day, the time zone of the column was changed: not co-located';
EXPLAIN SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_left AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_left AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_left AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 2. join by a hash of the day, the time zone of the column was changed: not co-located';
EXPLAIN SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_hash_left AS l INNER JOIN t_moved_zone_hash_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_hash_left AS l INNER JOIN t_moved_zone_hash_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.v), sum(r.w) FROM t_moved_zone_hash_left AS l INNER JOIN t_moved_zone_hash_right AS r ON l.ts = r.ts SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 3. GROUP BY a column that a merge aggregates: not co-located';
EXPLAIN SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_aggregate GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_aggregate GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_aggregate GROUP BY v) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 4. GROUP BY a column that a TTL aggregates: not co-located';
EXPLAIN SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 5. the same after the TTL was removed: not co-located';
ALTER TABLE t_moved_ttl REMOVE TTL;
EXPLAIN SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl GROUP BY v) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 6. join by the day, all rows are in the partitions of the current key: co-located';
EXPLAIN SELECT count(), sum(l.w), sum(r.w) FROM t_moved_zone_right AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.w), sum(r.w) FROM t_moved_zone_right AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts;
SELECT count(), sum(l.w), sum(r.w) FROM t_moved_zone_right AS l INNER JOIN t_moved_zone_right AS r ON l.ts = r.ts SETTINGS make_distributed_plan = 0;

SELECT '-- 7. a removed TTL changed a value between the smallest and the largest one: not co-located';
ALTER TABLE t_moved_ttl_inside REMOVE TTL;
EXPLAIN SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl_inside GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl_inside GROUP BY v);
SELECT count(), sum(c) FROM (SELECT v, count() AS c FROM t_moved_ttl_inside GROUP BY v) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

SELECT '-- 8. the same with a partition key of two columns: not co-located';
ALTER TABLE t_moved_ttl_two_columns REMOVE TTL;
EXPLAIN SELECT count(), sum(c) FROM (SELECT v, w, count() AS c FROM t_moved_ttl_two_columns GROUP BY v, w);
SELECT count(), sum(c) FROM (SELECT v, w, count() AS c FROM t_moved_ttl_two_columns GROUP BY v, w);
SELECT count(), sum(c) FROM (SELECT v, w, count() AS c FROM t_moved_ttl_two_columns GROUP BY v, w) SETTINGS make_distributed_plan = 0, allow_aggregate_partitions_independently = 0;

DROP TABLE t_moved_zone_left;
DROP TABLE t_moved_zone_right;
DROP TABLE t_moved_zone_hash_left;
DROP TABLE t_moved_zone_hash_right;
DROP TABLE t_moved_aggregate;
DROP TABLE t_moved_ttl;
DROP TABLE t_moved_ttl_inside;
DROP TABLE t_moved_ttl_two_columns;
