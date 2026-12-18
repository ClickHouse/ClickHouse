-- Tags: distributed, no-parallel
-- The two shard databases of `test_cluster_two_shards_different_databases` have fixed names.

CREATE DATABASE IF NOT EXISTS shard_0;
CREATE DATABASE IF NOT EXISTS shard_1;
DROP TABLE IF EXISTS dist_events;
DROP TABLE IF EXISTS shard_0.events_06301;
DROP TABLE IF EXISTS shard_1.events_06301;

CREATE TABLE shard_0.events_06301 (id UInt64, tenant UInt64, payload String) ENGINE = Memory;
CREATE TABLE shard_1.events_06301 AS shard_0.events_06301 ENGINE = Memory;
CREATE TABLE dist_events AS shard_0.events_06301
    ENGINE = Distributed(test_cluster_two_shards_different_databases, '', events_06301, intHash64(tenant));

-- Feed one sink blocks for shard 1, both, shard 0, both, shard 1, then one row for shard 0.
-- The mixed blocks start and end on the same shard. Only the middle row goes elsewhere.
INSERT INTO dist_events
SELECT
    number,
    [1000, 1005, 1009,  1000, 1001, 1005,  1001, 1002, 1003,  1002, 1009, 1003,  1005, 1009, 1000,  1004][number + 1],
    concat('event-', toString(number))
FROM numbers(16)
SETTINGS distributed_foreground_insert = 1, async_insert = 0, prefer_localhost_replica = 0,
         max_threads = 1, max_insert_threads = 1, max_block_size = 3, optimize_trivial_insert_select = 0;

SELECT id, tenant, payload, shard
FROM
(
    SELECT *, 0 AS shard FROM shard_0.events_06301
    UNION ALL
    SELECT *, 1 AS shard FROM shard_1.events_06301
)
ORDER BY id;

DROP TABLE dist_events;
DROP TABLE shard_0.events_06301;
DROP TABLE shard_1.events_06301;
