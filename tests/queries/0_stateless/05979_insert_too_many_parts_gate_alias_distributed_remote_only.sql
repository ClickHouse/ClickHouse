-- An `Alias` over a `Distributed` table must not enforce the `Too many parts` limits of the local table behind
-- it when the sharding key routes the block to a remote shard only: the write does not touch the local table,
-- just like the same INSERT into the `Distributed` table itself. A block routed to the local shard is rejected.
-- In `test_cluster_two_shards` the first shard (127.0.0.1) is local and the second one (127.0.0.2) is remote.

DROP TABLE IF EXISTS t_05979_alias;
DROP TABLE IF EXISTS t_05979_dist;
DROP TABLE IF EXISTS t_05979_local;

CREATE TABLE t_05979_local (n UInt64) ENGINE = MergeTree ORDER BY n
    SETTINGS parts_to_throw_insert = 1;
SYSTEM STOP MERGES t_05979_local;

CREATE TABLE t_05979_dist (n UInt64) ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), t_05979_local, n);
CREATE TABLE t_05979_alias ENGINE = Alias('t_05979_dist');

-- The rows queued for the remote shard are not sent: that write would be rejected by the full table.
SYSTEM STOP DISTRIBUTED SENDS t_05979_dist;

INSERT INTO t_05979_local VALUES (100);

SET prefer_localhost_replica = 1, distributed_foreground_insert = 0, send_logs_level = 'fatal';

-- `n = 1` goes to the second (remote) shard.
INSERT INTO t_05979_dist VALUES (1);
INSERT INTO t_05979_alias VALUES (1);

-- `n = 0` goes to the first (local) shard, which is full.
INSERT INTO t_05979_dist VALUES (0); -- { serverError TOO_MANY_PARTS }
INSERT INTO t_05979_alias VALUES (0); -- { serverError TOO_MANY_PARTS }

SELECT n FROM t_05979_local ORDER BY n;

DROP TABLE t_05979_alias;
DROP TABLE t_05979_dist;
DROP TABLE t_05979_local;
