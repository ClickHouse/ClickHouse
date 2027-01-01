-- A process started by the server must not inherit the server's outgoing connections, or closing one does not
-- reach the remote server: here a remote INSERT abandoned by its initiator would keep the table in use.

CREATE TABLE t (x UInt8) ENGINE = Memory;
CREATE TABLE dist (x UInt8) ENGINE = Distributed(test_unavailable_shard, currentDatabase(), t, x);

SET distributed_foreground_insert = 1, prefer_localhost_replica = 0, skip_unavailable_shards = 0;

-- Leave an idle connection to the available shard in its pool.
INSERT INTO dist SETTINGS insert_shard_id = 1 VALUES (0);

-- A new pool, so that the query below starts its process while that connection is idle.
SYSTEM RELOAD DICTIONARY executable_pool_simple;
SELECT dictGet('executable_pool_simple', 'a', toUInt64(1));

-- The second shard is unavailable: the INSERT fails after the first shard has started its part.
INSERT INTO dist VALUES (0), (1); -- { serverError NETWORK_ERROR }

-- The remote INSERT has ended, so it no longer locks the table. A DROP would also wait for the drops of other tables.
TRUNCATE TABLE t;

DROP TABLE t;
DROP TABLE dist;
