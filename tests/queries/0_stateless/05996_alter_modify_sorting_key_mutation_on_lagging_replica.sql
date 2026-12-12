-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about the mutations of ReplicatedMergeTree

-- A mutation cannot change a column of a previous sorting key while some data parts still have that key.
-- A replica knows the keys of the parts that it has. If it still has parts to get from other replicas,
-- it does not know their keys, so it refuses a mutation of a column of any previous sorting key:
-- such a mutation would never finish on the part that another replica has.

SET allow_experimental_modify_sorting_key = 1;
SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS t_modify_key_lagging_r1 SYNC;
DROP TABLE IF EXISTS t_modify_key_lagging_r2 SYNC;

CREATE TABLE t_modify_key_lagging_r1 (a UInt64, x UInt64, d UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lagging', 'r1') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

CREATE TABLE t_modify_key_lagging_r2 (a UInt64, x UInt64, d UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lagging', 'r2') ORDER BY x
SETTINGS merge_parts_with_previous_sorting_key = 0;

-- The first replica applies the change of the sorting key, but it does not get the part that has the previous one.
SYSTEM STOP FETCHES t_modify_key_lagging_r1;
INSERT INTO t_modify_key_lagging_r2 VALUES (1, 20, 0), (2, 10, 0);
ALTER TABLE t_modify_key_lagging_r2 MODIFY ORDER BY a SETTINGS alter_sync = 2;

SELECT name, sorting_key FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_modify\\_key\\_lagging\\_r%' ORDER BY name;
SELECT table, name, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_lagging\\_r%' AND active ORDER BY table, name;

SELECT '-- the replica without the part refuses a mutation of a column of the previous sorting key';
ALTER TABLE t_modify_key_lagging_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 0; -- { serverError CANNOT_ASSIGN_ALTER }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_lagging_r2';

SELECT '-- a mutation of another column is assigned';
ALTER TABLE t_modify_key_lagging_r1 UPDATE d = d + 1 WHERE 1 SETTINGS mutations_sync = 0;

SELECT '-- with the part, the replica knows that it has the previous sorting key';
SYSTEM START FETCHES t_modify_key_lagging_r1;
SYSTEM SYNC REPLICA t_modify_key_lagging_r1;
-- Mutations are done in their order, so this one waits for the previous one on both replicas.
ALTER TABLE t_modify_key_lagging_r1 UPDATE d = d WHERE 0 SETTINGS mutations_sync = 2;
ALTER TABLE t_modify_key_lagging_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 0; -- { serverError CANNOT_UPDATE_COLUMN }
SELECT a, x, d FROM t_modify_key_lagging_r1 ORDER BY a;

SELECT '-- after a merge has rewritten the part with the current sorting key, the column can be changed';
OPTIMIZE TABLE t_modify_key_lagging_r1 FINAL;
SYSTEM SYNC REPLICA t_modify_key_lagging_r2;
SELECT table, sorting_key_version FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_lagging\\_r%' AND active ORDER BY table;
ALTER TABLE t_modify_key_lagging_r1 UPDATE x = x + 100 WHERE 1 SETTINGS mutations_sync = 2;
SELECT a, x, d FROM t_modify_key_lagging_r1 ORDER BY a;
SELECT a, x, d FROM t_modify_key_lagging_r2 ORDER BY a;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_lagging_r2' AND NOT is_done;

DROP TABLE t_modify_key_lagging_r1 SYNC;
DROP TABLE t_modify_key_lagging_r2 SYNC;
