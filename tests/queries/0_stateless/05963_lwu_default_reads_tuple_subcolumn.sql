-- A missing `DEFAULT` column reading a subcolumn of another missing column (`z DEFAULT a + b.x`) is evaluated again
-- after a lightweight `UPDATE` of a column it reads, while the block already holds the whole parent `b`.

SET allow_experimental_lightweight_update = 1;
SET apply_patch_parts = 1;

DROP TABLE IF EXISTS t_lwu_default_tuple_subcolumn;

-- A vertical merge is disabled: it reads `z` without `b` and cannot evaluate `b.x`, regardless of patches
-- (a separate issue, it happens without a lightweight `UPDATE` as well).
CREATE TABLE t_lwu_default_tuple_subcolumn (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0,
    vertical_merge_algorithm_min_columns_to_activate = 1000;

INSERT INTO t_lwu_default_tuple_subcolumn VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_default_tuple_subcolumn;

ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN a UInt64 DEFAULT 5;
ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN b Tuple(x UInt64, y UInt64) DEFAULT tuple(100, 200);
ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN z UInt64 DEFAULT a + b.x;

SELECT id, a, b, z FROM t_lwu_default_tuple_subcolumn ORDER BY id;
UPDATE t_lwu_default_tuple_subcolumn SET a = 6 WHERE id = 1;
SELECT id, a, b, z FROM t_lwu_default_tuple_subcolumn ORDER BY id;
SELECT id, b, z FROM t_lwu_default_tuple_subcolumn ORDER BY id;

ALTER TABLE t_lwu_default_tuple_subcolumn MODIFY SETTING apply_patches_on_merge = 1;
SYSTEM START MERGES t_lwu_default_tuple_subcolumn;
OPTIMIZE TABLE t_lwu_default_tuple_subcolumn FINAL;
SELECT id, a, b, z FROM t_lwu_default_tuple_subcolumn ORDER BY id;

DROP TABLE t_lwu_default_tuple_subcolumn;

-- The parent evaluated before `PREWHERE` is kept for the step after it.
CREATE TABLE t_lwu_default_tuple_subcolumn (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0;

INSERT INTO t_lwu_default_tuple_subcolumn VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_default_tuple_subcolumn;

ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN a UInt64 DEFAULT 5;
ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN b Tuple(x UInt64, y UInt64) DEFAULT tuple(a + 100, a + 200);
ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN z UInt64 DEFAULT tupleElement(b, 1);
ALTER TABLE t_lwu_default_tuple_subcolumn ADD COLUMN y UInt64 DEFAULT b.y;

SELECT id, b, z, y FROM t_lwu_default_tuple_subcolumn PREWHERE z != 0 ORDER BY id;
UPDATE t_lwu_default_tuple_subcolumn SET a = 6 WHERE id = 1;
SELECT id, b, z, y FROM t_lwu_default_tuple_subcolumn PREWHERE z != 0 ORDER BY id;
SELECT id, b, z, y FROM t_lwu_default_tuple_subcolumn WHERE z != 0 ORDER BY id SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_lwu_default_tuple_subcolumn;
