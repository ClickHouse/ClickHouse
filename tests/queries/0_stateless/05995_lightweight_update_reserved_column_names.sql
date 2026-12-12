-- Tags: no-simple-replicated-merge-tree
-- Tag no-simple-replicated-merge-tree: lightweight updates are not supported

-- Lightweight updates are not supported for a table with a column named like a virtual column that patch parts use.
-- `UPDATE` is rejected; `DELETE` and `ALTER UPDATE` fall back to a mutation when the mode allows it.

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;
SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;
SET allow_reserved_column_names = 1;

DROP TABLE IF EXISTS t_lwu_reserved;
DROP TABLE IF EXISTS t_lwu_reserved_2;
DROP TABLE IF EXISTS t_lwu_reserved_3;
DROP TABLE IF EXISTS t_lwu_reserved_4;
DROP TABLE IF EXISTS t_lwu_reserved_5;
DROP TABLE IF EXISTS t_lwu_reserved_6;

CREATE TABLE t_lwu_reserved (_part UInt32, k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_lwu_reserved VALUES (1, 1, 100), (2, 2, 200), (3, 3, 300), (4, 4, 400);

UPDATE t_lwu_reserved SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }

DELETE FROM t_lwu_reserved WHERE k = 3 SETTINGS lightweight_delete_mode = 'lightweight_update_force'; -- { serverError SUPPORT_IS_DISABLED }
DELETE FROM t_lwu_reserved WHERE k = 3 SETTINGS lightweight_delete_mode = 'lightweight_update';

ALTER TABLE t_lwu_reserved UPDATE x = 999 WHERE k = 2 SETTINGS alter_update_mode = 'lightweight_force'; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_lwu_reserved UPDATE x = 999 WHERE k = 2 SETTINGS alter_update_mode = 'lightweight';

SELECT _part, k, x FROM t_lwu_reserved ORDER BY k;
-- Both fallbacks ran as mutations.
SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't_lwu_reserved' ORDER BY command;

-- Without the column, lightweight updates work.
ALTER TABLE t_lwu_reserved RENAME COLUMN _part TO part;
UPDATE t_lwu_reserved SET x = 1000 WHERE k = 4;
SELECT part, k, x FROM t_lwu_reserved ORDER BY k;

CREATE TABLE t_lwu_reserved_2 (k UInt32, x UInt32, _part_offset UInt64, _part_data_version UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_lwu_reserved_2', 'r1') ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_lwu_reserved_2 VALUES (1, 100, 0, 0), (2, 200, 0, 0);
UPDATE t_lwu_reserved_2 SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_2 DROP COLUMN _part_offset;
UPDATE t_lwu_reserved_2 SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_2 DROP COLUMN _part_data_version;
UPDATE t_lwu_reserved_2 SET x = 999 WHERE k = 2;
SELECT k, x FROM t_lwu_reserved_2 ORDER BY k;

CREATE TABLE t_lwu_reserved_3 (k UInt32, x UInt32, _part String MATERIALIZED 'm') ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_lwu_reserved_3 (k, x) VALUES (1, 100), (2, 200);
UPDATE t_lwu_reserved_3 SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_3 DROP COLUMN _part;
UPDATE t_lwu_reserved_3 SET x = 999 WHERE k = 2;
SELECT k, x FROM t_lwu_reserved_3 ORDER BY k;

CREATE TABLE t_lwu_reserved_4 (k UInt32, x UInt32, _part String ALIAS 'a') ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_lwu_reserved_4 VALUES (1, 100), (2, 200);
UPDATE t_lwu_reserved_4 SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_4 DROP COLUMN _part;
UPDATE t_lwu_reserved_4 SET x = 999 WHERE k = 2;
SELECT k, x FROM t_lwu_reserved_4 ORDER BY k;

-- `_part_offset` alone is rejected even with `patch_parts_version = 'v2'`, whose patch parts do not store it.
CREATE TABLE t_lwu_reserved_5 (k UInt32, x UInt32, _part_offset UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_lwu_reserved_5 VALUES (1, 100, 0), (2, 200, 0);
UPDATE t_lwu_reserved_5 SET x = 999 WHERE k = 2; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_5 DROP COLUMN _part_offset;
UPDATE t_lwu_reserved_5 SET x = 999 WHERE k = 2;
SELECT k, x FROM t_lwu_reserved_5 ORDER BY k;

-- A column added when a patch part already exists: new lightweight updates are rejected, the patch part is still handled.
CREATE TABLE t_lwu_reserved_6 (k UInt32, x UInt32) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
SYSTEM STOP MERGES t_lwu_reserved_6;
INSERT INTO t_lwu_reserved_6 VALUES (1, 100), (2, 200);
UPDATE t_lwu_reserved_6 SET x = 999 WHERE k = 2;
ALTER TABLE t_lwu_reserved_6 ADD COLUMN _part_data_version UInt64;
UPDATE t_lwu_reserved_6 SET x = 1 WHERE k = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_lwu_reserved_6 DETACH PARTITION tuple(); -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM t_lwu_reserved_6;

DROP TABLE t_lwu_reserved;
DROP TABLE t_lwu_reserved_2;
DROP TABLE t_lwu_reserved_3;
DROP TABLE t_lwu_reserved_4;
DROP TABLE t_lwu_reserved_5;
DROP TABLE t_lwu_reserved_6;
