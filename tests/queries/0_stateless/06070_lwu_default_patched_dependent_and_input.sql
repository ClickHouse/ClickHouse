-- A lightweight `UPDATE` sets both a missing column `a` and the missing `DEFAULT` column `z` that reads it, in some rows.
-- In those rows `z` holds the patched value, so its expression must not be executed on the patched `a` there:
-- `intDiv(100, 1 - a)` would divide by zero. `ALTER TABLE ... UPDATE` evaluates it from `a = 0` and then writes `999`.
-- `w DEFAULT intDiv(1000, z)` reads `z` and must read its final value, not a placeholder.

SET allow_experimental_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_dep_v1;
DROP TABLE IF EXISTS t_lwu_dep_v2;

CREATE TABLE t_lwu_dep_v1 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
CREATE TABLE t_lwu_dep_v2 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_dep_v1 VALUES (0), (1);
INSERT INTO t_lwu_dep_v2 VALUES (0), (1);

SYSTEM STOP MERGES t_lwu_dep_v1;
SYSTEM STOP MERGES t_lwu_dep_v2;

ALTER TABLE t_lwu_dep_v1 ADD COLUMN a UInt32;
ALTER TABLE t_lwu_dep_v2 ADD COLUMN a UInt32;
ALTER TABLE t_lwu_dep_v1 ADD COLUMN z UInt32 DEFAULT intDiv(100, 1 - a);
ALTER TABLE t_lwu_dep_v2 ADD COLUMN z UInt32 DEFAULT intDiv(100, 1 - a);
ALTER TABLE t_lwu_dep_v1 ADD COLUMN w UInt32 DEFAULT intDiv(1000, z);
ALTER TABLE t_lwu_dep_v2 ADD COLUMN w UInt32 DEFAULT intDiv(1000, z);

UPDATE t_lwu_dep_v1 SET a = 1, z = 999 WHERE id = 0;
UPDATE t_lwu_dep_v2 SET a = 1, z = 999 WHERE id = 0;

SELECT 'v1';
SELECT id, z FROM t_lwu_dep_v1 ORDER BY id;
SELECT id, a, z FROM t_lwu_dep_v1 ORDER BY id;
SELECT id, w FROM t_lwu_dep_v1 ORDER BY id;
SELECT id, z, w FROM t_lwu_dep_v1 ORDER BY id;
SELECT id, z FROM t_lwu_dep_v1 PREWHERE a = 1 ORDER BY id;
SELECT id, w FROM t_lwu_dep_v1 PREWHERE z > 0 ORDER BY id;

SELECT 'v2';
SELECT id, z FROM t_lwu_dep_v2 ORDER BY id;
SELECT id, a, z FROM t_lwu_dep_v2 ORDER BY id;
SELECT id, w FROM t_lwu_dep_v2 ORDER BY id;
SELECT id, z, w FROM t_lwu_dep_v2 ORDER BY id;
SELECT id, z FROM t_lwu_dep_v2 PREWHERE a = 1 ORDER BY id;
SELECT id, w FROM t_lwu_dep_v2 PREWHERE z > 0 ORDER BY id;

SELECT 'merge';
ALTER TABLE t_lwu_dep_v2 MODIFY SETTING apply_patches_on_merge = 1;
SYSTEM START MERGES t_lwu_dep_v2;
OPTIMIZE TABLE t_lwu_dep_v2 FINAL SETTINGS mutations_sync = 2;
SELECT id, a, z, w FROM t_lwu_dep_v2 ORDER BY id;

DROP TABLE t_lwu_dep_v1;
DROP TABLE t_lwu_dep_v2;
