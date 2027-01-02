-- Tags: distributed

-- The server that receives an INSERT into a `Distributed` table does not know `share_nested_offsets` of the table on the shard.

CREATE TABLE t_independent (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 0;
CREATE TABLE t_shared (k UInt8, `n.a` Array(UInt8), `n.b` Array(UInt8)) ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
CREATE TABLE d_independent AS t_independent ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_independent);
CREATE TABLE d_shared AS t_shared ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_shared);
CREATE TABLE a_distributed ENGINE = Alias('d_independent');
CREATE TABLE b_distributed AS t_independent ENGINE = Buffer(currentDatabase(), d_independent, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);

-- The shard checks a synchronous INSERT.
INSERT INTO d_independent SETTINGS distributed_foreground_insert = 1, prefer_localhost_replica = 0 VALUES (1, [1, 2], [3]);
INSERT INTO d_independent SETTINGS distributed_foreground_insert = 1, prefer_localhost_replica = 1 VALUES (2, [1, 2], [3]);
INSERT INTO FUNCTION remote('127.0.0.1', currentDatabase(), t_independent) SETTINGS distributed_foreground_insert = 0 VALUES (3, [1, 2], [3]);
INSERT INTO a_distributed SETTINGS distributed_foreground_insert = 1 VALUES (4, [1, 2], [3]);
SELECT * FROM t_independent ORDER BY k;

INSERT INTO d_shared SETTINGS distributed_foreground_insert = 1, prefer_localhost_replica = 0 VALUES (1, [1, 2], [3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO d_shared SETTINGS distributed_foreground_insert = 1, prefer_localhost_replica = 1 VALUES (1, [1, 2], [3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- A block that is sent after the INSERT is checked before it is stored.
INSERT INTO d_independent SETTINGS distributed_foreground_insert = 0 VALUES (5, [1, 2], [3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO a_distributed SETTINGS distributed_foreground_insert = 0 VALUES (5, [1, 2], [3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO b_distributed SETTINGS distributed_foreground_insert = 1 VALUES (5, [1, 2], [3]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

DROP TABLE b_distributed;
DROP TABLE a_distributed;
DROP TABLE d_independent;
DROP TABLE d_shared;
DROP TABLE t_independent;
DROP TABLE t_shared;
