-- A plan that already carries the `SHUFFLE` rewrite of `ORDER BY rand()` is optimized a second time:
-- a parallel-replicas read optimizes the plan of the local replica on its own and splices it back into
-- the outer plan, and the same plan is serialized to the other replicas. Lazy materialization then sees
-- the shuffle and must keep its replacement key column, whose values the shuffle overwrites in place.
-- Expected behaviour: `query_plan_use_shuffle_for_order_by_rand` and
-- `query_plan_optimize_lazy_materialization` in docs/en/operations/settings/settings.md promise that
-- both only change how the query is executed, never its result: `ORDER BY rand() LIMIT n` returns n
-- whole rows of the table.

DROP TABLE IF EXISTS t_lazy_shuffle_ser;

CREATE TABLE t_lazy_shuffle_ser (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_lazy_shuffle_ser SELECT number, repeat('x', 100) FROM numbers(1000);

SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10000;
SET query_plan_use_shuffle_for_order_by_rand = 1;
SET serialize_query_plan = 1;
SET max_rows_to_sort = 0, max_bytes_to_sort = 0;
SET max_bytes_before_external_sort = 0, max_bytes_ratio_before_external_sort = 0;

-- The initiator ships the shuffled plan; every replica optimizes the deserialized plan again.
SET automatic_parallel_replicas_mode = 0;
SET enable_parallel_replicas = 1;
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';

SELECT count(), countIf(s = repeat('x', 100)), uniqExact(k) = count(), max(k) < 1000
FROM (SELECT k, s FROM t_lazy_shuffle_ser ORDER BY rand() LIMIT 5);

SELECT count(), countIf(s = repeat('x', 100))
FROM (SELECT k, s FROM t_lazy_shuffle_ser WHERE k % 2 = 0 ORDER BY rand() LIMIT 7);

-- The key of `ORDER BY rand()` is the only column the query returns, so lazy materialization has
-- nothing to defer and leaves the plan as it is. The `SHUFFLE` rewrite then still replaces the
-- sorting, and the plan that carries it is optimized once more as a part of the outer plan.
-- `rand()` is documented to return `UInt32` (docs/en/sql-reference/functions/random-functions.md).
SELECT count(), toTypeName(any(r))
FROM (SELECT rand() AS r FROM t_lazy_shuffle_ser ORDER BY r LIMIT 5);

-- The same queries without the shuffle rewrite: the result may not depend on it.
SET query_plan_use_shuffle_for_order_by_rand = 0;

SELECT count(), countIf(s = repeat('x', 100)), uniqExact(k) = count(), max(k) < 1000
FROM (SELECT k, s FROM t_lazy_shuffle_ser ORDER BY rand() LIMIT 5);

SELECT count(), countIf(s = repeat('x', 100))
FROM (SELECT k, s FROM t_lazy_shuffle_ser WHERE k % 2 = 0 ORDER BY rand() LIMIT 7);

SELECT count(), toTypeName(any(r))
FROM (SELECT rand() AS r FROM t_lazy_shuffle_ser ORDER BY r LIMIT 5);

DROP TABLE t_lazy_shuffle_ser;
