-- A lightweight UPDATE that runs while the updated parts are still unmerged produces a
-- patch part covering several source parts. Reading the part that later covers them applies
-- the patch by joining on `_block_number`/`_block_offset` (docs/reference/statements/update.mdx,
-- sections "Lightweight updates are immediately visible in queries" and the join mode at the
-- end of "Patch parts"). This test covers a patch whose block range is a strict subset of the
-- block range of the part it is applied to: rows below, above and inside-but-not-in the patch
-- keep their old value, the two patched rows get the new one.

DROP TABLE IF EXISTS t_patch_join_range;

SET enable_lightweight_update = 1;
SET apply_patch_parts = 1;

CREATE TABLE t_patch_join_range (id UInt64, v UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    patch_parts_version = 'v1',
    apply_patches_on_merge = 0,
    remove_unused_patch_parts = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    index_granularity = 8192,
    index_granularity_bytes = 0;

-- One part per row, so every row gets its own block number 1 .. 5.
SYSTEM STOP MERGES t_patch_join_range;

INSERT INTO t_patch_join_range VALUES (1, 0);
INSERT INTO t_patch_join_range VALUES (2, 0);
INSERT INTO t_patch_join_range VALUES (3, 0);
INSERT INTO t_patch_join_range VALUES (4, 0);
INSERT INTO t_patch_join_range VALUES (5, 0);

-- The patch part holds the block numbers 2 and 4 only, and names two source parts.
UPDATE t_patch_join_range SET v = 7 WHERE id IN (2, 4);

-- After the merge one part covers the block numbers 1 .. 5, so the patch is applied by join.
SYSTEM START MERGES t_patch_join_range;
OPTIMIZE TABLE t_patch_join_range PARTITION ID 'all' FINAL;

SELECT id, v FROM t_patch_join_range ORDER BY id;
SELECT count() FROM t_patch_join_range WHERE v = 7;

DROP TABLE t_patch_join_range;
