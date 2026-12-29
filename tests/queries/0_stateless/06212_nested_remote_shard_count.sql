-- Tags: shard

-- https://github.com/ClickHouse/ClickHouse/issues/138877
-- An inner `remote` must see its own `_shard_count`, not the one of the enclosing `remote`.

-- Issue repro: the outer read has one shard, the inner read has two; `shardCount` must return 2.
SELECT c
FROM remote('127.0.0.1', view(
    SELECT shardCount() AS c
    FROM remote('127.0.0.{1,2}', system.one)
))
ORDER BY c
SETTINGS serialize_query_plan = 0,
         prefer_localhost_replica = 0,
         enable_parallel_replicas = 0,
         make_distributed_plan = 0;

-- Guard: `_shard_num` was already overwritten per shard and must keep working in the same nested setup.
SELECT n
FROM remote('127.0.0.1', view(
    SELECT shardNum() AS n
    FROM remote('127.0.0.{1,2}', system.one)
))
ORDER BY n
SETTINGS serialize_query_plan = 0,
         prefer_localhost_replica = 0,
         enable_parallel_replicas = 0,
         make_distributed_plan = 0;

-- Guard: a plain single-level `remote` keeps returning its shard count and shard numbers.
SELECT shardNum() AS n, shardCount() AS c
FROM remote('127.0.0.{1,2}', system.one)
ORDER BY n
SETTINGS prefer_localhost_replica = 0;
