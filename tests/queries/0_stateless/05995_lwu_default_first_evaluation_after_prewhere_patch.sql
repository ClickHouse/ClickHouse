-- A missing column `a` read by `PREWHERE` (to evaluate `x DEFAULT a + 1`) is patched there. A later reader evaluates
-- another `DEFAULT` reading `a` for the first time: it must evaluate it as if both were evaluated in one reader before
-- the patches, and then again from the patched `a` only in the rows that still hold the `DEFAULT`.

-- Disable force_primary_key_reverse_order: `ALTER TABLE ... MODIFY ORDER BY` cannot express `DESC`, so it would change the direction of a forced descending key
SET force_primary_key_reverse_order = 0;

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

-- A missing sort-key column `k DEFAULT a + 100` read after `PREWHERE` keeps the value its `DEFAULT` gave before the patch to `a`.
DROP TABLE IF EXISTS t_lwu_first_eval_key;
CREATE TABLE t_lwu_first_eval_key (id UInt32, suffix UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
INSERT INTO t_lwu_first_eval_key VALUES (0, 0), (0, 1);
SYSTEM STOP MERGES t_lwu_first_eval_key;
ALTER TABLE t_lwu_first_eval_key ADD COLUMN a UInt32 DEFAULT 0;
ALTER TABLE t_lwu_first_eval_key ADD COLUMN k UInt32, MODIFY ORDER BY (id, k);
ALTER TABLE t_lwu_first_eval_key MODIFY COLUMN k UInt32 DEFAULT a + 100;
ALTER TABLE t_lwu_first_eval_key ADD COLUMN x UInt32 DEFAULT a + 1;
UPDATE t_lwu_first_eval_key SET a = 10 WHERE suffix = 0;
SELECT 'v1, sort key';
SELECT suffix, a, k FROM t_lwu_first_eval_key PREWHERE x > 0 ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 1;
SELECT suffix, a, k FROM t_lwu_first_eval_key PREWHERE x > 0 ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 0;
DROP TABLE t_lwu_first_eval_key;

-- A v1 patch updates the stored `a` (to the same value) and the missing `p`. It is applied to `a` before the defaults
-- are evaluated, and once more for `p` after: the second time it writes nothing to `a`, so `b DEFAULT a + rand64()`
-- is not evaluated anew, and `z` and the sort-key `k` keep agreeing, also after a merge.
DROP TABLE IF EXISTS t_lwu_first_eval_shared;
CREATE TABLE t_lwu_first_eval_shared (id UInt32, a UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
INSERT INTO t_lwu_first_eval_shared VALUES (0, 5), (1, 5);
SYSTEM STOP MERGES t_lwu_first_eval_shared;
ALTER TABLE t_lwu_first_eval_shared ADD COLUMN p UInt64 DEFAULT 0;
ALTER TABLE t_lwu_first_eval_shared ADD COLUMN b UInt64 DEFAULT a + rand64();
ALTER TABLE t_lwu_first_eval_shared ADD COLUMN k UInt64, MODIFY ORDER BY (id, k);
ALTER TABLE t_lwu_first_eval_shared MODIFY COLUMN k UInt64 DEFAULT b;
ALTER TABLE t_lwu_first_eval_shared ADD COLUMN z UInt64 DEFAULT b;
UPDATE t_lwu_first_eval_shared SET a = 5, p = 9 WHERE 1;
SELECT 'v1, shared intermediate';
SELECT id, a, p, z = k FROM t_lwu_first_eval_shared ORDER BY id;
ALTER TABLE t_lwu_first_eval_shared MODIFY SETTING apply_patches_on_merge = 1, enable_vertical_merge_algorithm = 0;
SYSTEM START MERGES t_lwu_first_eval_shared;
OPTIMIZE TABLE t_lwu_first_eval_shared FINAL;
SELECT id, a, p, z = k FROM t_lwu_first_eval_shared ORDER BY id SETTINGS apply_patch_parts = 0;
DROP TABLE t_lwu_first_eval_shared;
