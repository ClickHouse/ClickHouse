-- Tags: shard
-- https://github.com/ClickHouse/ClickHouse/issues/143457
-- A negative `Int16` sharding key is taken modulo the number of shards in the same width for a constant
-- as for a column, so `optimize_skip_unused_shards` keeps the shard of -1. Each shard returns only its own values.

SELECT arraySort(groupArray(c0))
FROM remote('127.0.0.{1..7}', view(SELECT arrayJoin(CAST([-1, 1, 2], 'Array(Int16)')) AS c0 WHERE toUInt32(c0) % 7 = shardNum() - 1), c0)
WHERE c0 IN (-1, 1, 2)
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0, prefer_localhost_replica = 0;
