-- Tags: distributed

DROP TABLE IF EXISTS dist_throw;
DROP TABLE IF EXISTS dist_delay;
DROP TABLE IF EXISTS queue_dst;

CREATE TABLE queue_dst (x UInt64) ENGINE = Memory;
CREATE TABLE dist_throw AS queue_dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), queue_dst)
    SETTINGS bytes_to_throw_insert = 1;
CREATE TABLE dist_delay AS queue_dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), queue_dst)
    SETTINGS bytes_to_delay_insert = 1, max_delay_to_insert = 1;

-- Force the network path even on localhost and keep one oversized file in each queue.
SET prefer_localhost_replica = 0, async_insert = 0, distributed_foreground_insert = 0;
SYSTEM STOP DISTRIBUTED SENDS dist_throw;
SYSTEM STOP DISTRIBUTED SENDS dist_delay;
INSERT INTO dist_throw VALUES (1);
INSERT INTO dist_delay VALUES (2);

-- Both ways of selecting foreground delivery must bypass both queue limits.
INSERT INTO dist_throw SETTINGS distributed_foreground_insert = 1 VALUES (3);
INSERT INTO dist_delay SETTINGS distributed_foreground_insert = 1 VALUES (4);
INSERT INTO dist_throw SETTINGS insert_shard_id = 1 VALUES (5);
INSERT INTO dist_delay SETTINGS insert_shard_id = 1 VALUES (6);

-- The limits still apply to background writes, and the queued rows are still pending.
INSERT INTO dist_throw SELECT 7; -- { serverError DISTRIBUTED_TOO_MANY_PENDING_BYTES }
INSERT INTO dist_delay SELECT 8; -- { serverError DISTRIBUTED_TOO_MANY_PENDING_BYTES }
SELECT arraySort(groupArray(x)) FROM queue_dst;
SELECT table, sum(data_files) FROM system.distribution_queue
WHERE database = currentDatabase() AND table IN ('dist_throw', 'dist_delay')
GROUP BY table ORDER BY table;

SYSTEM FLUSH DISTRIBUTED dist_throw;
SYSTEM FLUSH DISTRIBUTED dist_delay;
SELECT arraySort(groupArray(x)) FROM queue_dst;

DROP TABLE dist_throw;
DROP TABLE dist_delay;
DROP TABLE queue_dst;
