-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: the parallel replicas jobs set `parallel_replicas_plan_based` in a profile, and `compatibility`
-- leaves such a setting alone, so the implicit change below would not happen there.

-- `compatibility` with a version before plan-based parallel replicas became the default sets `parallel_replicas_plan_based`
-- back to `false` in a subquery, implicitly. One query uses one implementation of parallel replicas, so a subquery that
-- switches to query-based parallel replicas this way is rejected, the same as with an explicit setting.

DROP TABLE IF EXISTS t_05962;
CREATE TABLE t_05962 (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_05962 SELECT number, number % 1000 FROM numbers(200000);

SET automatic_parallel_replicas_mode = 0, enable_parallel_replicas = 1,
    max_parallel_replicas = 3, parallel_replicas_for_non_replicated_merge_tree = 1,
    parallel_replicas_min_number_of_rows_per_replica = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

-- Plan-based parallel replicas by default, query-based in the subquery through `compatibility`.
SELECT sum(c) FROM (SELECT y, count() AS c FROM t_05962 GROUP BY y SETTINGS compatibility = '26.11'); -- { serverError INCORRECT_QUERY }
SELECT count() FROM t_05962 WHERE x IN (SELECT x FROM t_05962 WHERE y < 5 SETTINGS compatibility = '26.11'); -- { serverError INCORRECT_QUERY }

-- `compatibility` leaves an explicit setting of the query alone, so the subquery keeps the query's implementation.
SELECT sum(c) FROM (SELECT y, count() AS c FROM t_05962 GROUP BY y SETTINGS compatibility = '26.11')
SETTINGS parallel_replicas_plan_based = 1;
SELECT sum(c) FROM (SELECT y, count() AS c FROM t_05962 GROUP BY y SETTINGS compatibility = '26.11')
SETTINGS parallel_replicas_plan_based = 0;

-- A version after the change does not touch the setting.
SELECT sum(c) FROM (SELECT y, count() AS c FROM t_05962 GROUP BY y SETTINGS compatibility = '26.12');

DROP TABLE t_05962;
