-- Tags: no-parallel-replicas
-- The sliced pool is used for local reading only.

-- The probe side of a hash join read in order through the sliced pool is not gated on the seal of the
-- build side (see enable_join_seal_gated_reading): the pool's sources are plain, and the read keeps the
-- read-time index analysis of the join's runtime filter instead. Without the pool the read is gated.

SET enable_join_runtime_filters = 1;
SET enable_join_seal_gated_reading = 1;
SET enable_parallel_replicas = 0;
SET optimize_read_in_order = 1;
SET query_plan_read_in_order_through_join = 1;
SET read_in_order_use_virtual_row = 1;
SET read_in_order_use_sliced_pool = 1;
-- A read with preliminary merges does not go through the pool.
SET read_in_order_two_level_merge_threshold = 100;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';

DROP TABLE IF EXISTS t_sliced_seal_probe;
DROP TABLE IF EXISTS t_sliced_seal_build;

CREATE TABLE t_sliced_seal_probe (k UInt64, v String) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 8, auto_statistics_types = '';
INSERT INTO t_sliced_seal_probe SELECT number, toString(number) FROM numbers(50000);

CREATE TABLE t_sliced_seal_build (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_sliced_seal_build SELECT number * 10000 FROM numbers(5);

SELECT p.k FROM t_sliced_seal_probe AS p JOIN t_sliced_seal_build AS b ON p.k = b.k ORDER BY p.k LIMIT 3;
SELECT p.k FROM t_sliced_seal_probe AS p JOIN t_sliced_seal_build AS b ON p.k = b.k ORDER BY p.k DESC LIMIT 3;

SELECT 'sliced pool: router', countIf(explain LIKE '%MergeTreeInOrderSliceRouter%') > 0, 'gated reads', countIf(explain LIKE '%SealGatedRead%')
FROM (EXPLAIN PIPELINE SELECT p.k FROM t_sliced_seal_probe AS p JOIN t_sliced_seal_build AS b ON p.k = b.k ORDER BY p.k LIMIT 3);

SELECT 'per-part reading: router', countIf(explain LIKE '%MergeTreeInOrderSliceRouter%'), 'gated reads', countIf(explain LIKE '%SealGatedRead%') > 0
FROM (EXPLAIN PIPELINE SELECT p.k FROM t_sliced_seal_probe AS p JOIN t_sliced_seal_build AS b ON p.k = b.k ORDER BY p.k LIMIT 3
    SETTINGS read_in_order_use_sliced_pool = 0);

DROP TABLE t_sliced_seal_probe;
DROP TABLE t_sliced_seal_build;

-- A read of the probe plan of automatic parallel replicas has no index conditions.
-- The seal gating must not analyze it to learn about the pool: `force_data_skipping_indices` fails on such an analysis.
DROP TABLE IF EXISTS t_sliced_seal_a;
DROP TABLE IF EXISTS t_sliced_seal_b;
DROP TABLE IF EXISTS t_sliced_seal_c;

CREATE TABLE t_sliced_seal_a (k UInt64, v UInt64, INDEX idx v TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_sliced_seal_b AS t_sliced_seal_a;
CREATE TABLE t_sliced_seal_c AS t_sliced_seal_a;
INSERT INTO t_sliced_seal_a SELECT number, number FROM numbers(1000);
INSERT INTO t_sliced_seal_b SELECT number, number FROM numbers(1000);
INSERT INTO t_sliced_seal_c SELECT number, number FROM numbers(1000);

SELECT sum(l.k) FROM t_sliced_seal_a AS l INNER JOIN
(
    SELECT b.k AS k FROM t_sliced_seal_b AS b INNER JOIN t_sliced_seal_c AS c ON b.k = c.k
    WHERE b.v = 123 AND c.v = 123 ORDER BY b.k LIMIT 10
) AS r ON l.k = r.k
WHERE l.v = 123
SETTINGS force_data_skipping_indices = 'idx', join_algorithm = 'hash', join_runtime_filter_min_probe_rows = 0,
    query_plan_read_in_order_through_join = 'force', enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 2,
    parallel_replicas_local_plan = 1, parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 2,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    automatic_parallel_replicas_min_bytes_per_replica = 0;

DROP TABLE t_sliced_seal_a;
DROP TABLE t_sliced_seal_b;
DROP TABLE t_sliced_seal_c;
