-- Tags: shard

-- With 7 shards, -1 goes to a different shard modulo 2^32 than modulo 2^64.

DROP TABLE IF EXISTS t_06201;
CREATE TABLE t_06201 (c0 Int32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_06201 VALUES (-1), (1), (2);

SELECT arraySort(groupArray(c0)) FROM remote('127.0.0.{1..7}', currentDatabase(), t_06201, c0) WHERE c0 IN (-1, 1, 2)
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1, prefer_localhost_replica = 0;

SELECT arraySort(groupArray(c0)) FROM remote('127.0.0.{1..7}', currentDatabase(), t_06201, c0) WHERE c0 IN (-1, 1, 2)
SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1, prefer_localhost_replica = 1;

DROP TABLE t_06201;
