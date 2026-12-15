-- A missing column `a` read by `PREWHERE` (to evaluate `x DEFAULT a + 1`) is patched there. A later reader evaluates
-- another `DEFAULT` reading `a` for the first time: it must evaluate it as if both were evaluated in one reader before
-- the patches, and then again from the patched `a` only in the rows that still hold the `DEFAULT`.

SET allow_experimental_lightweight_update = 1;
SET enable_multiple_prewhere_read_steps = 1;

-- `z` is patched in row 0 before `a` is patched to 0 there: `intDiv(100, a)` must not be executed on the patched `a` in that row.
DROP TABLE IF EXISTS t_lwu_first_eval_div;
CREATE TABLE t_lwu_first_eval_div (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
INSERT INTO t_lwu_first_eval_div VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_first_eval_div;
ALTER TABLE t_lwu_first_eval_div ADD COLUMN a UInt32 DEFAULT 1;
ALTER TABLE t_lwu_first_eval_div ADD COLUMN x UInt32 DEFAULT a + 1;
ALTER TABLE t_lwu_first_eval_div ADD COLUMN z UInt32 DEFAULT intDiv(100, a);
UPDATE t_lwu_first_eval_div SET z = 999 WHERE id = 0;
UPDATE t_lwu_first_eval_div SET a = 0 WHERE id = 0;
SELECT 'v1, division';
SELECT id, x, z FROM t_lwu_first_eval_div PREWHERE x > 0 ORDER BY id;
SELECT id, x, z FROM t_lwu_first_eval_div ORDER BY id;
DROP TABLE t_lwu_first_eval_div;

DROP TABLE IF EXISTS t_lwu_first_eval_div_v2;
CREATE TABLE t_lwu_first_eval_div_v2 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';
INSERT INTO t_lwu_first_eval_div_v2 VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_first_eval_div_v2;
ALTER TABLE t_lwu_first_eval_div_v2 ADD COLUMN a UInt32 DEFAULT 1;
ALTER TABLE t_lwu_first_eval_div_v2 ADD COLUMN x UInt32 DEFAULT a + 1;
ALTER TABLE t_lwu_first_eval_div_v2 ADD COLUMN z UInt32 DEFAULT intDiv(100, a);
UPDATE t_lwu_first_eval_div_v2 SET z = 999 WHERE id = 0;
UPDATE t_lwu_first_eval_div_v2 SET a = 0 WHERE id = 0;
SELECT 'v2, division';
SELECT id, x, z FROM t_lwu_first_eval_div_v2 PREWHERE x > 0 ORDER BY id;
SELECT id, x, z FROM t_lwu_first_eval_div_v2 ORDER BY id;
DROP TABLE t_lwu_first_eval_div_v2;
