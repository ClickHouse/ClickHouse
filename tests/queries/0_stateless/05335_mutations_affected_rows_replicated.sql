-- Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
-- Tag zookeeper: the test uses `ReplicatedMergeTree` tables.
-- Tag no-shared-merge-tree: the affected rows are counted by each replica of `ReplicatedMergeTree` for the parts it mutates itself.
-- Tag no-simple-replicated-merge-tree: the affected rows are counted only for `MergeTree` and `ReplicatedMergeTree`.

-- Tests for `affected_rows` in `system.mutations` for `ReplicatedMergeTree`.
-- Each replica counts the rows of the parts it mutates itself, so both replicas report the same counts.
-- A replica that fetches a mutated part from another replica does not count its rows.
-- The counts are tracked in memory and are reset when the table is reloaded.
-- The case that applies mutations together then checks in `system.part_log` that the part was never mutated to a version
-- before the one of the last queued mutation, which is the last but one in `system.mutations` (`mutations batched together`).
-- `system.mutations` returns the rows of a table in the order of the mutations and of the commands in a mutation,
-- so the queries need no `ORDER BY`.

-- 1. A delete, both replicas mutate the part
SELECT '-- delete';
DROP TABLE IF EXISTS t_delete_r1 SYNC;
DROP TABLE IF EXISTS t_delete_r2 SYNC;
CREATE TABLE t_delete_r1 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_delete', 'r1') ORDER BY id;
CREATE TABLE t_delete_r2 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_delete', 'r2') ORDER BY id;
INSERT INTO t_delete_r1 SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_delete_r2;
ALTER TABLE t_delete_r1 DELETE WHERE id < 3 SETTINGS mutations_sync = 2;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_delete_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_delete_r2';
DROP TABLE t_delete_r1 SYNC;
DROP TABLE t_delete_r2 SYNC;

-- 2. An update, both replicas mutate the part
SELECT '-- update';
DROP TABLE IF EXISTS t_update_r1 SYNC;
DROP TABLE IF EXISTS t_update_r2 SYNC;
CREATE TABLE t_update_r1 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_update', 'r1') ORDER BY id;
CREATE TABLE t_update_r2 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_update', 'r2') ORDER BY id;
INSERT INTO t_update_r1 (id) SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_update_r2;
ALTER TABLE t_update_r1 UPDATE v = 1 WHERE id < 4 SETTINGS mutations_sync = 2;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_update_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_update_r2';
DROP TABLE t_update_r1 SYNC;
DROP TABLE t_update_r2 SYNC;

-- 3. A delete and then an update in one mutation, the update counts only the rows that are not deleted
SELECT '-- delete then update';
DROP TABLE IF EXISTS t_delete_update_r1 SYNC;
DROP TABLE IF EXISTS t_delete_update_r2 SYNC;
CREATE TABLE t_delete_update_r1 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_delete_update', 'r1') ORDER BY id;
CREATE TABLE t_delete_update_r2 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_delete_update', 'r2') ORDER BY id;
INSERT INTO t_delete_update_r1 (id) SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_delete_update_r2;
ALTER TABLE t_delete_update_r1 DELETE WHERE id < 3, UPDATE v = 1 WHERE id < 5 SETTINGS mutations_sync = 2;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_delete_update_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_delete_update_r2';
DROP TABLE t_delete_update_r1 SYNC;
DROP TABLE t_delete_update_r2 SYNC;

-- 4. The same as 3, but in several mutations applied together, and a no-op mutation `DELETE WHERE 0` waits for them
SELECT '-- batch delete update';
DROP TABLE IF EXISTS t_batch_r1 SYNC;
DROP TABLE IF EXISTS t_batch_r2 SYNC;
-- `SYSTEM STOP MERGES` does not stop a mutation from being assigned to a part of a `ReplicatedMergeTree` table, so the mutations
-- are held back with `max_replicated_mutations_in_queue = 0` until all of them are queued.
CREATE TABLE t_batch_r1 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_batch', 'r1') ORDER BY id
    SETTINGS max_replicated_mutations_in_queue = 0;
CREATE TABLE t_batch_r2 (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_batch', 'r2') ORDER BY id
    SETTINGS max_replicated_mutations_in_queue = 0;
INSERT INTO t_batch_r1 (id) SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_batch_r2;
ALTER TABLE t_batch_r1 DELETE WHERE id < 3;
ALTER TABLE t_batch_r1 UPDATE v = 1 WHERE id < 5;
ALTER TABLE t_batch_r1 MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_batch_r2 MODIFY SETTING max_replicated_mutations_in_queue = 8;
ALTER TABLE t_batch_r1 DELETE WHERE 0 SETTINGS mutations_sync = 2;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_batch_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_batch_r2';
SYSTEM FLUSH LOGS part_log;
SELECT if(min(toUInt64(extract(part_name, '\\d+$'))) >= (SELECT block_numbers.number[1] FROM system.mutations WHERE database = currentDatabase() AND table = 't_batch_r1' ORDER BY 1 DESC LIMIT 1 OFFSET 1), 'mutations batched together', 'mutations not batched') FROM system.part_log WHERE event_date >= yesterday() AND database = currentDatabase() AND table IN ('t_batch_r1', 't_batch_r2') AND event_type = 'MutatePart';
DROP TABLE t_batch_r1 SYNC;
DROP TABLE t_batch_r2 SYNC;

-- 5. The second replica fetches the mutated part instead of mutating it, so it does not count the rows
SELECT '-- fetched part';
DROP TABLE IF EXISTS t_fetch_r1 SYNC;
DROP TABLE IF EXISTS t_fetch_r2 SYNC;
CREATE TABLE t_fetch_r1 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_fetch', 'r1') ORDER BY id
    SETTINGS always_fetch_mutated_part = 0;
CREATE TABLE t_fetch_r2 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_fetch', 'r2') ORDER BY id
    SETTINGS always_fetch_mutated_part = 1;
INSERT INTO t_fetch_r1 SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_fetch_r2;
ALTER TABLE t_fetch_r1 DELETE WHERE id < 3 SETTINGS mutations_sync = 2;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_fetch_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_fetch_r2';
DROP TABLE t_fetch_r1 SYNC;
DROP TABLE t_fetch_r2 SYNC;

-- 6. The counts are reset when the table is reloaded, the other replica keeps them
SELECT '-- reloaded table';
DROP TABLE IF EXISTS t_reload_r1 SYNC;
DROP TABLE IF EXISTS t_reload_r2 SYNC;
CREATE TABLE t_reload_r1 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_reload', 'r1') ORDER BY id;
CREATE TABLE t_reload_r2 (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_reload', 'r2') ORDER BY id;
INSERT INTO t_reload_r1 SELECT number FROM numbers(10);
SYSTEM SYNC REPLICA t_reload_r2;
ALTER TABLE t_reload_r1 DELETE WHERE id < 3 SETTINGS mutations_sync = 2;
DETACH TABLE t_reload_r1;
ATTACH TABLE t_reload_r1;
SELECT 'r1', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_reload_r1';
SELECT 'r2', affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't_reload_r2';
DROP TABLE t_reload_r1 SYNC;
DROP TABLE t_reload_r2 SYNC;
