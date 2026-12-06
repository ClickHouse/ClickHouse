-- Tags: no-random-settings
-- The expressions of an outer query must not be pushed into the shard plan of a subquery that reads a
-- `Distributed` table through the plan-level distributed read: they would be evaluated once per shard
-- and with the settings of the subquery.

SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS scope_dist;
DROP TABLE IF EXISTS scope_src;

CREATE TABLE scope_src (x UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO scope_src SELECT number FROM numbers(10);
CREATE TABLE scope_dist AS scope_src ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), scope_src);

-- `rowNumberInAllBlocks` counts the rows of all shards together.
SELECT count(), uniqExact(n), min(n), max(n)
FROM
(
    SELECT rowNumberInAllBlocks() AS n
    FROM
    (
        SELECT x FROM scope_dist
        SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1, prefer_localhost_replica = 0
    )
);

-- `CAST` uses the settings of the outer query.
SELECT count()
FROM
(
    SELECT CAST(concat('Sat, 18 Aug 2018 07:22:', leftPad(toString(x % 60), 2, '0'), ' GMT') AS DateTime)
    FROM
    (
        SELECT x FROM scope_dist
        SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1,
            cast_string_to_date_time_mode = 'basic', prefer_localhost_replica = 0
    )
)
SETTINGS cast_string_to_date_time_mode = 'best_effort';

-- The filter of the subquery runs on the shards, the outer filter on the initiator.
SELECT count(), sum(x)
FROM
(
    SELECT x FROM scope_dist WHERE x > 2
    SETTINGS serialize_query_plan = 1, query_plan_optimize_distributed_lazy_materialization = 1, prefer_localhost_replica = 0
)
WHERE x < 8;

DROP TABLE scope_dist;
DROP TABLE scope_src;
