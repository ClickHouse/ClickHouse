-- A compound alias of a sharding key on the right of `IN` means the aliased expression, and not the column of the same name.
-- The shards do not exist: the rows stay in the queue, and the flush at `DROP TABLE` fails.
SET send_logs_level = 'fatal';
DROP TABLE IF EXISTS t_dst_06211;
CREATE TABLE t_dst_06211 (a UInt64, b UInt64, `c.x` Array(UInt64))
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum([a] AS `c.x`) + ifNull(b IN c.x, 0));
SYSTEM STOP DISTRIBUTED SENDS t_dst_06211;
INSERT INTO t_dst_06211 SETTINGS distributed_foreground_insert = 0 VALUES (1, 1, []);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06211';
DROP TABLE t_dst_06211;

-- An identifier on the right of `IN` that defines a compound alias, which is used elsewhere in the key.
DROP TABLE IF EXISTS t_dst_06211_define;
CREATE TABLE t_dst_06211_define (a UInt64, b UInt64, `c.x` Array(UInt64))
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum([a] AS arr) + ifNull(b IN (arr AS `c.x`), 0) + length(c.x));
SYSTEM STOP DISTRIBUTED SENDS t_dst_06211_define;
INSERT INTO t_dst_06211_define SETTINGS distributed_foreground_insert = 0 VALUES (1, 1, []);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06211_define';
DROP TABLE t_dst_06211_define;
