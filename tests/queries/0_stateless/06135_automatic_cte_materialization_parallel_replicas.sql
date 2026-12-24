-- With parallel replicas, the query reading a local table is sent to the replicas after the analysis,
-- so a CTE must not be materialized automatically: it was an exception `NOT_FOUND_COLUMN_IN_BLOCK`.
-- See https://github.com/ClickHouse/ClickHouse/issues/120179 for the same exception with an explicit `MATERIALIZED` CTE.

SET enable_analyzer = 1;
-- A `GROUP BY` over a `MergeTree` table that may be done in order is not materialized automatically.
SET optimize_aggregation_in_order = 0;
SET enable_materialized_cte = 0;
SET enable_automatic_cte_materialization = 1;

DROP TABLE IF EXISTS t_auto_cte_parallel_replicas;
CREATE TABLE t_auto_cte_parallel_replicas (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO t_auto_cte_parallel_replicas SELECT number FROM numbers(100000);

WITH c AS (SELECT max(number) AS r FROM numbers(2))
SELECT n IN (SELECT toUInt64(a.r = b.r) FROM c AS a, c AS b)
FROM t_auto_cte_parallel_replicas WHERE n = 1
SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1,
    automatic_parallel_replicas_mode = 0, max_threads = 1,
    parallel_replicas_local_plan = 0, parallel_replicas_prefer_local_replica = 0;

-- The same when only a nested query enables parallel replicas with its own `SETTINGS` clause.
SELECT *
FROM
(
    WITH c AS (SELECT max(number) AS r FROM numbers(2))
    SELECT n IN (SELECT toUInt64(a.r = b.r) FROM c AS a, c AS b)
    FROM t_auto_cte_parallel_replicas WHERE n = 1
    SETTINGS enable_parallel_replicas = 1, max_parallel_replicas = 2,
        cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
        parallel_replicas_for_non_replicated_merge_tree = 1,
        automatic_parallel_replicas_mode = 0, max_threads = 1,
        parallel_replicas_local_plan = 0, parallel_replicas_prefer_local_replica = 0
)
SETTINGS enable_parallel_replicas = 0;

-- Without parallel replicas the same CTE is materialized.
SELECT countIf(explain LIKE '%Materializing CTE%')
FROM (EXPLAIN
    WITH c AS (SELECT max(number) AS r FROM numbers(2))
    SELECT n IN (SELECT toUInt64(a.r = b.r) FROM c AS a, c AS b)
    FROM t_auto_cte_parallel_replicas WHERE n = 1
    SETTINGS enable_parallel_replicas = 0);

DROP TABLE t_auto_cte_parallel_replicas;
