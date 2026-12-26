-- Tags: shard
-- Both shards point to this server. Pruning to one shard would halve the count.
DROP TABLE IF EXISTS dyn_fixed_dist;
DROP TABLE IF EXISTS dyn_fixed_src;
CREATE TABLE dyn_fixed_src (s String, n UInt8) ENGINE = Memory;
INSERT INTO dyn_fixed_src VALUES ('ab', 1), ('ab\0\0', 1);
CREATE TABLE dyn_fixed_dist AS dyn_fixed_src
ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dyn_fixed_src, intDiv(length(s), 2) - 1);

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT count() FROM dyn_fixed_dist WHERE (s, n) IN ((x, 1))
SETTINGS optimize_skip_unused_shards = 1, prefer_localhost_replica = 0;

DROP TABLE dyn_fixed_dist;
DROP TABLE dyn_fixed_src;
