-- An `Alias` over a `Distributed` table enforces the `Too many parts` limits of the local table behind it before
-- it forwards the write, but only if the write reaches that table: with `insert_shard_id` only the selected shard
-- is written. Here the first shard is local and full, and the second one is remote (and unavailable), so an INSERT
-- into the second shard must not be rejected by the limits of the local table - it fails to connect instead,
-- like the same INSERT into the `Distributed` table itself.

DROP TABLE IF EXISTS t_05900_alias;
DROP TABLE IF EXISTS t_05900_dist;
DROP TABLE IF EXISTS t_05900_local;

CREATE TABLE t_05900_local (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS parts_to_throw_insert = 1;
SYSTEM STOP MERGES t_05900_local;

CREATE TABLE t_05900_dist (n UInt64) ENGINE = Distributed(test_unavailable_shard, currentDatabase(), t_05900_local);
CREATE TABLE t_05900_alias ENGINE = Alias('t_05900_dist');

INSERT INTO t_05900_local VALUES (100);

SET prefer_localhost_replica = 1, send_logs_level = 'fatal';

-- The local shard is full.
INSERT INTO t_05900_dist SETTINGS insert_shard_id = 1 VALUES (1); -- { serverError TOO_MANY_PARTS }
INSERT INTO t_05900_alias SETTINGS insert_shard_id = 1 VALUES (1); -- { serverError TOO_MANY_PARTS }

-- The remote shard is not, but it is unavailable.
INSERT INTO t_05900_dist SETTINGS insert_shard_id = 2 VALUES (2); -- { serverError NETWORK_ERROR }
INSERT INTO t_05900_alias SETTINGS insert_shard_id = 2 VALUES (2); -- { serverError NETWORK_ERROR }

SELECT n FROM t_05900_local ORDER BY n;

DROP TABLE t_05900_alias;
DROP TABLE t_05900_dist;
DROP TABLE t_05900_local;
