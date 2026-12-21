-- Tags: shard
SET distributed_aggregation_memory_efficient = 1, prefer_localhost_replica = 0;
SET group_by_two_level_threshold = 64, group_by_two_level_threshold_bytes = 0, enable_adaptive_aggregator = 0;
SET max_threads = 1, max_bytes_before_external_group_by = 1000000000, collect_hash_table_stats_during_aggregation = 0;

-- The first shard sends two-level results. The other shards send seven groups and one group.
-- Each key must merge with its counterpart in the original bucket on the first shard.
SELECT count(), countIf(c = 3), countIf(c = 2), sum(c)
FROM
(
    SELECT n, count() AS c
    FROM remote('127.0.0.{1,2,3}', view(
        SELECT number + 1 AS n FROM numbers(1024) WHERE number < multiIf(shardNum() = 1, 1024, shardNum() = 2, 7, 1)))
    GROUP BY n
);

-- The NULL key goes to bucket zero. The other buckets share aggregate states from the same source.
SELECT count(), sumIf(c, isNull(k)), sum(c), sum(s), sum(u)
FROM
(
    SELECT toLowCardinality(toString(nullIf(n, 1))) AS k, count() AS c, sum(n) AS s, uniqExact(n) AS u
    FROM remote('127.0.0.{1,2,3}', view(
        SELECT number + 1 AS n FROM numbers(1024) WHERE number < multiIf(shardNum() = 1, 1024, shardNum() = 2, 7, 1)))
    GROUP BY k
);
