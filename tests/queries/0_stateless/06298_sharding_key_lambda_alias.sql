-- An alias defined in the body of a lambda of a sharding key means its expression outside the lambda too,
-- and not the column of the same name.
-- The shards do not exist: the rows stay in the queue, and the flush at `DROP TABLE` fails.
SET send_logs_level = 'fatal';
DROP TABLE IF EXISTS t_dst_06298;
CREATE TABLE t_dst_06298 (a UInt64, c UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum(arrayMap(x -> (a AS c), [1])) + c);
SYSTEM STOP DISTRIBUTED SENDS t_dst_06298;
INSERT INTO t_dst_06298 SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06298';
DROP TABLE t_dst_06298;

-- An alias that depends on the parameter of the lambda is not substituted: outside the lambda `c` is the column.
DROP TABLE IF EXISTS t_dst_06298_parameter;
CREATE TABLE t_dst_06298_parameter (a UInt64, c UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum(arrayMap(x -> (x AS c), [1])) + c);
SYSTEM STOP DISTRIBUTED SENDS t_dst_06298_parameter;
INSERT INTO t_dst_06298_parameter SETTINGS distributed_foreground_insert = 0 VALUES (1, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06298_parameter';
DROP TABLE t_dst_06298_parameter;

-- A chain of aliases of a lambda is resolved: outside the lambda `z` is `c`, which is `a`, so the key is `3 * a`.
DROP TABLE IF EXISTS t_dst_06298_chain;
CREATE TABLE t_dst_06298_chain (a UInt64, c UInt64, z UInt64)
ENGINE = Remote('127.0.0.{1,2}:19999', 'default', 'unused', 'default', '', arraySum(arrayMap(x -> (a AS c) + (c AS z), [1])) + z);
SYSTEM STOP DISTRIBUTED SENDS t_dst_06298_chain;
INSERT INTO t_dst_06298_chain SETTINGS distributed_foreground_insert = 0 VALUES (1, 0, 0);
SELECT extract(data_path, 'shard[0-9]+_replica[0-9]+'), data_files FROM system.distribution_queue WHERE database = currentDatabase() AND table = 't_dst_06298_chain';
DROP TABLE t_dst_06298_chain;
