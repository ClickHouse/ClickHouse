-- Tags: shard
-- https://github.com/ClickHouse/ClickHouse/issues/143457
-- -1 of Int16 goes to a different shard modulo 2^16 than modulo 2^32 with 7 shards, and -1 of Int8 modulo 2^8 with 11.
-- Each shard of the view returns only the values that an insert puts there.

SELECT arraySort(groupArray(c0))
FROM remote('127.0.0.{1..7}',
    view(SELECT arrayJoin(CAST([-1, 1, 2], 'Array(Int16)')) AS c0 WHERE toUInt32(c0) % 7 = shardNum() - 1), c0)
WHERE c0 IN (-1, 1, 2)
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0, prefer_localhost_replica = 0;

SELECT arraySort(groupArray(c0))
FROM remote('127.0.0.{1..11}',
    view(SELECT arrayJoin(CAST([-1, 1, 2], 'Array(Int8)')) AS c0 WHERE toUInt32(c0) % 11 = shardNum() - 1), c0)
WHERE c0 IN (-1, 1, 2)
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0, prefer_localhost_replica = 0;
