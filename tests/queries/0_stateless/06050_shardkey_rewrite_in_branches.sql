-- Tags: shard
-- Tag shard: the rewrite only runs when the optimized cluster has more than one shard
--
-- `optimize_skip_unused_shards_rewrite_in` (docs/en/operations/settings/settings.md) prunes the
-- constant set of an `IN` over the sharding column down to the elements routed to each shard. The
-- pruning also renames the expression, so it is confined to the filters and to an `IN` whose first
-- argument really is the sharding column of the distributed table; every other shape must be left
-- alone, or the shard returns a block the initiator cannot bind by name. 05071 covers the shapes
-- that are skipped because the name escapes the filters; this test covers the ones that are skipped
-- because the `IN` itself does not describe the sharding column, plus the degenerate sets.
--
-- Both shards of `test_cluster_two_shards` read the same local table, which does not respect the
-- sharding key, so the assertion is the set of distinct keys: pruning a set to the elements routed
-- to a shard may not change it.

DROP TABLE IF EXISTS data_06050;
DROP TABLE IF EXISTS dist_06050;

CREATE TABLE data_06050 (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key;
INSERT INTO data_06050 VALUES (1, 10), (2, 20);
CREATE TABLE dist_06050 AS data_06050 ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), data_06050, key);

-- Needed by the target and randomized by the test runner.
SET prefer_localhost_replica = 0;
SET optimize_skip_unused_shards = 1;
SET optimize_skip_unused_shards_rewrite_in = 1;
SET force_primary_key_reverse_order = 0;

-- `d.key IN (1, 2)` routes 1 to the second shard and 2 to the first one, so it keeps both shards in
-- the optimized cluster, which is what makes the rewrite run at all. The second `IN` of every query
-- is the shape under test.

-- The first argument is an expression, not a column, so there is no column to route.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND (d.key % 10) IN (1, 2) ORDER BY d.key;
-- A column of another table of the same query is not routed by this sharding key, even when it
-- carries the same name as the sharding column.
SELECT DISTINCT d.key FROM dist_06050 AS d JOIN data_06050 AS o ON d.key = o.key
WHERE d.key IN (1, 2) AND o.key IN (1, 2) ORDER BY d.key;
-- A column of the distributed table that is not the sharding column is not routed by it either.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND d.value IN (10, 20) ORDER BY d.key;
-- A right-hand side that is not a constant is a set, and a set cannot be pruned element by element.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND d.key IN (SELECT 1) ORDER BY d.key;
-- A single element is a scalar constant and not a tuple, so there is no set to prune.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND NOT (d.key IN (3)) ORDER BY d.key;
-- The degenerate empty tuple stays empty: nothing routes anywhere and `IN ()` keeps matching no row.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND NOT (d.key IN tuple()) ORDER BY d.key;
-- Both 2 and 4 route to the first shard, so that shard keeps the whole set while the second one
-- keeps a single element of it; either way no row that the shard holds can match a dropped element.
SELECT DISTINCT d.key FROM dist_06050 AS d WHERE d.key IN (1, 2) AND NOT (d.key IN (2, 4)) ORDER BY d.key;

DROP TABLE dist_06050;
DROP TABLE data_06050;
