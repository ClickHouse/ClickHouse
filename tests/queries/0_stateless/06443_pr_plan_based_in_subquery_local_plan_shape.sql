-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- With plan-based parallel replicas, the local replica must build the `IN` sets of a subquery at the same place in the plan as the
-- remote replicas, above the whole plan fragment. Otherwise an optimization that does not look through the step that builds them
-- changes the read only on the remote replicas: they read in another order, or read a projection, and the coordinator throws.

DROP TABLE IF EXISTS t_shape_a;
DROP TABLE IF EXISTS t_shape_b;
DROP TABLE IF EXISTS t_shape_f;
DROP TABLE IF EXISTS t_shape_p;
DROP TABLE IF EXISTS t_shape_fp;

CREATE TABLE t_shape_a (k UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY (k DESC, k2 DESC)
    SETTINGS index_granularity = 128, allow_experimental_reverse_key = 1;
CREATE TABLE t_shape_b AS t_shape_a;
SYSTEM STOP MERGES t_shape_a;
SYSTEM STOP MERGES t_shape_b;
INSERT INTO t_shape_a SELECT intDiv(number, 1000), number % 50, number FROM numbers(30000);
INSERT INTO t_shape_a SELECT intDiv(number, 1000), number % 50, number FROM numbers(30000);
INSERT INTO t_shape_b SELECT * FROM t_shape_a;
CREATE TABLE t_shape_f (x UInt64) ENGINE = Memory AS SELECT 3;

CREATE TABLE t_shape_p (k UInt64, v UInt64, PROJECTION p (SELECT k, count(), sum(v) GROUP BY k))
    ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_shape_p SELECT intDiv(number, 20), number FROM numbers(3000000);
CREATE TABLE t_shape_fp (x UInt64) ENGINE = Memory AS SELECT number * 3 FROM numbers(50000);

SET enable_analyzer = 1, enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, automatic_parallel_replicas_mode = 0,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_local_plan = 1;

-- The predicate `k IN set` is copied across the join. A one-element set fixes `k`, which changes the read order.
SELECT 'join';
SELECT count(), sum(a.v), sum(b.v)
FROM t_shape_a AS a INNER JOIN (SELECT * FROM t_shape_b WHERE k IN (SELECT x FROM t_shape_f)) AS b ON a.k = b.k
SETTINGS join_algorithm = 'full_sorting_merge';

-- The aggregation over the subquery can be answered by the projection.
SELECT 'aggregate projection';
SELECT count(), sum(c), sum(s)
FROM (SELECT k, count() AS c, sum(v) AS s FROM (SELECT * FROM t_shape_p WHERE k IN (SELECT x FROM t_shape_fp)) GROUP BY k)
SETTINGS optimize_aggregation_in_order = 1;

DROP TABLE t_shape_a;
DROP TABLE t_shape_b;
DROP TABLE t_shape_f;
DROP TABLE t_shape_p;
DROP TABLE t_shape_fp;
