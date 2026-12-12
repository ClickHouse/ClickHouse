-- A missing `DEFAULT` column `z DEFAULT intDiv(100, a)` reads a missing column `a` that has no `DEFAULT` of its own and that
-- a lightweight `UPDATE` set to a nonzero value. `z` must be evaluated from the patched value only: evaluating it from the
-- default of the type of `a` first would throw a division by zero.

SET allow_experimental_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_intdiv_v1;
DROP TABLE IF EXISTS t_lwu_intdiv_v2;

CREATE TABLE t_lwu_intdiv_v1 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
CREATE TABLE t_lwu_intdiv_v2 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_intdiv_v1 VALUES (0);
INSERT INTO t_lwu_intdiv_v2 VALUES (0);

SYSTEM STOP MERGES t_lwu_intdiv_v1;
SYSTEM STOP MERGES t_lwu_intdiv_v2;

ALTER TABLE t_lwu_intdiv_v1 ADD COLUMN a UInt32;
ALTER TABLE t_lwu_intdiv_v2 ADD COLUMN a UInt32;

UPDATE t_lwu_intdiv_v1 SET a = 5 WHERE 1;
UPDATE t_lwu_intdiv_v2 SET a = 5 WHERE 1;

ALTER TABLE t_lwu_intdiv_v1 ADD COLUMN z UInt32 DEFAULT intDiv(100, a);
ALTER TABLE t_lwu_intdiv_v2 ADD COLUMN z UInt32 DEFAULT intDiv(100, a);

SELECT 'v1';
SELECT a, z FROM t_lwu_intdiv_v1;
SELECT z FROM t_lwu_intdiv_v1;
SELECT a, z FROM t_lwu_intdiv_v1 PREWHERE a = 5;

SELECT 'v2';
SELECT a, z FROM t_lwu_intdiv_v2;
SELECT z FROM t_lwu_intdiv_v2;
SELECT a, z FROM t_lwu_intdiv_v2 PREWHERE a = 5;

SELECT 'merge';
ALTER TABLE t_lwu_intdiv_v2 MODIFY SETTING apply_patches_on_merge = 1;
SYSTEM START MERGES t_lwu_intdiv_v2;
OPTIMIZE TABLE t_lwu_intdiv_v2 FINAL;
SELECT a, z FROM t_lwu_intdiv_v2;

DROP TABLE t_lwu_intdiv_v1;
DROP TABLE t_lwu_intdiv_v2;
