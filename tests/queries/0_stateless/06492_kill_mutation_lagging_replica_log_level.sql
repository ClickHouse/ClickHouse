-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- no-replicated-database: the test creates both replicas of a table itself
-- no-shared-merge-tree: replicas of SharedMergeTree do not compare the parts that they mutate

-- A replica that did not execute a mutation before it was killed downloads the part from a replica that did.
-- This is an error in the log only if the lagging replica changed something itself.

SET insert_keeper_fault_injection_probability = 0;
SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_kill_r1 SYNC;
DROP TABLE IF EXISTS t_kill_r2 SYNC;
DROP TABLE IF EXISTS t_kill_mixed_r1 SYNC;
DROP TABLE IF EXISTS t_kill_mixed_r2 SYNC;
DROP TABLE IF EXISTS t_kill_patch_r1 SYNC;
DROP TABLE IF EXISTS t_kill_patch_r2 SYNC;

-- 1. The only mutation of the entry is killed.
CREATE TABLE t_kill_r1 (k UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill', 'r1') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0;
CREATE TABLE t_kill_r2 (k UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill', 'r2') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0;

INSERT INTO t_kill_r1 SELECT number, number FROM numbers(100);
SYSTEM SYNC REPLICA t_kill_r2;
SYSTEM STOP MERGES t_kill_r2;
ALTER TABLE t_kill_r1 UPDATE v = v + 1000 WHERE k < 10 SETTINGS mutations_sync = 1;
SYSTEM SYNC REPLICA t_kill_r2 PULL;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_kill_r2' AND mutation_id = '0000000000' SYNC FORMAT Null;
SYSTEM START MERGES t_kill_r2;
SYSTEM SYNC REPLICA t_kill_r2;

SELECT 't_kill', (SELECT sum(v) FROM t_kill_r1), (SELECT sum(v) FROM t_kill_r2);

-- 2. The entry also has mutations that are not killed. They change nothing here, but the replica does execute them.
-- `max_replicated_mutations_in_queue = 0` holds the mutations back until all of them can go into one entry.
CREATE TABLE t_kill_mixed_r1 (k UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill_mixed', 'r1') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0, max_replicated_mutations_in_queue = 0;
CREATE TABLE t_kill_mixed_r2 (k UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill_mixed', 'r2') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0, max_replicated_mutations_in_queue = 0;

INSERT INTO t_kill_mixed_r1 SELECT number, number FROM numbers(100);
SYSTEM SYNC REPLICA t_kill_mixed_r2;
SYSTEM STOP MERGES t_kill_mixed_r2;
ALTER TABLE t_kill_mixed_r1 UPDATE v = v + 1000 WHERE k < 10 SETTINGS mutations_sync = 0;
ALTER TABLE t_kill_mixed_r1 UPDATE v = 0 WHERE 0 SETTINGS mutations_sync = 0;
ALTER TABLE t_kill_mixed_r1 MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_kill_mixed_r1 UPDATE v = 0 WHERE 0 SETTINGS mutations_sync = 1;
SYSTEM SYNC REPLICA t_kill_mixed_r2 PULL;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_kill_mixed_r2' AND mutation_id = '0000000000' SYNC FORMAT Null;
SYSTEM START MERGES t_kill_mixed_r2;
SYSTEM SYNC REPLICA t_kill_mixed_r2;

SELECT 't_kill_mixed', (SELECT sum(v) FROM t_kill_mixed_r1), (SELECT sum(v) FROM t_kill_mixed_r2);

-- 3. The only mutation of the entry is killed, but the replica applies a patch part.
CREATE TABLE t_kill_patch_r1 (k UInt64, v UInt64, w UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill_patch', 'r1') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0, enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE t_kill_patch_r2 (k UInt64, v UInt64, w UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_kill_patch', 'r2') ORDER BY k
SETTINGS old_parts_lifetime = 480, allow_remote_fs_zero_copy_replication = 0, enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_kill_patch_r1 SELECT number, number, number FROM numbers(100);
UPDATE t_kill_patch_r1 SET w = 0 WHERE k < 50;
SYSTEM SYNC REPLICA t_kill_patch_r2;
SYSTEM STOP MERGES t_kill_patch_r2;
ALTER TABLE t_kill_patch_r1 UPDATE v = v + 1000 WHERE k < 10 SETTINGS mutations_sync = 1;
SYSTEM SYNC REPLICA t_kill_patch_r2 PULL;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_kill_patch_r2' AND mutation_id = '0000000000' SYNC FORMAT Null;
SYSTEM START MERGES t_kill_patch_r2;
SYSTEM SYNC REPLICA t_kill_patch_r2;

SELECT 't_kill_patch', (SELECT (sum(v), sum(w)) FROM t_kill_patch_r1), (SELECT (sum(v), sum(w)) FROM t_kill_patch_r2);

SYSTEM FLUSH LOGS text_log;

-- The name of the logger starts with the UUID of the table, or with its full name if it has no UUID.
SELECT DISTINCT t.name, l.level
FROM system.text_log AS l
INNER JOIN
(
    SELECT name, if(uuid = '00000000-0000-0000-0000-000000000000', database || '.' || name, toString(uuid)) AS logger_prefix
    FROM system.tables
    WHERE database = currentDatabase()
) AS t ON splitByString('::', l.logger_name)[1] = t.logger_prefix
WHERE l.event_date >= yesterday() AND l.event_time >= now() - INTERVAL 10 MINUTE
    AND l.logger_name LIKE '%(MutateFromLogEntryTask)'
    AND l.message LIKE '%CHECKSUM_DOESNT_MATCH%'
ORDER BY t.name;

DROP TABLE t_kill_r1 SYNC;
DROP TABLE t_kill_r2 SYNC;
DROP TABLE t_kill_mixed_r1 SYNC;
DROP TABLE t_kill_mixed_r2 SYNC;
DROP TABLE t_kill_patch_r1 SYNC;
DROP TABLE t_kill_patch_r2 SYNC;
