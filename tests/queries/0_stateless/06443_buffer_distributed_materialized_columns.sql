-- Tags: distributed

SET distributed_foreground_insert = 1;
SET async_insert = 0;
CREATE TABLE dst (id UInt64, m String MATERIALIZED 'computed') ENGINE = Memory;
CREATE TABLE dist AS dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst);

SET insert_allow_materialized_columns = 1;
INSERT INTO dist (id, m) VALUES (1, 'given');
CREATE TABLE buf_keep (id UInt64, m String)
ENGINE = Buffer(currentDatabase(), dist, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

-- Each buffer must use its creation setting even if the session setting changes before the flush.
SET insert_allow_materialized_columns = 0;
INSERT INTO buf_keep VALUES (2, 'given');
OPTIMIZE TABLE buf_keep;
CREATE TABLE buf_compute (id UInt64, m String)
ENGINE = Buffer(currentDatabase(), dist, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

SET insert_allow_materialized_columns = 1;
INSERT INTO buf_compute VALUES (3, 'ignored');
-- Discarding the supplied column here produces an expected warning.
SET send_logs_level = 'error';
OPTIMIZE TABLE buf_compute;
SELECT id, m FROM dst ORDER BY id;

DROP TABLE buf_keep, buf_compute, dist, dst;
