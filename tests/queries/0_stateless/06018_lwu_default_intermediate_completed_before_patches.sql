-- `b DEFAULT intDiv(100, a)` is read by `x` and `y`, none of these columns is stored in the part. In row 0, both `x` and `y`
-- are overwritten by a lightweight `UPDATE`, and then `a` is set to 0. The step after `PREWHERE` evaluates `b` in the rows
-- the step before it did not need, from the value of `a` before the patches; it must not execute `intDiv(100, 0)` for a row
-- in which no column reading `b` keeps its `DEFAULT`.

SET allow_experimental_lightweight_update = 1;
SET enable_multiple_prewhere_read_steps = 0;

DROP TABLE IF EXISTS t_lwu_intermediate_completed;

CREATE TABLE t_lwu_intermediate_completed (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0;

INSERT INTO t_lwu_intermediate_completed VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_intermediate_completed;

ALTER TABLE t_lwu_intermediate_completed ADD COLUMN a UInt32 DEFAULT 1;
ALTER TABLE t_lwu_intermediate_completed ADD COLUMN b UInt32 DEFAULT intDiv(100, a);
ALTER TABLE t_lwu_intermediate_completed ADD COLUMN x UInt32 DEFAULT b;
ALTER TABLE t_lwu_intermediate_completed ADD COLUMN y UInt32 DEFAULT b;

UPDATE t_lwu_intermediate_completed SET x = 999, y = 888 WHERE id = 0;
UPDATE t_lwu_intermediate_completed SET a = 0 WHERE id = 0;

SELECT id, x, y FROM t_lwu_intermediate_completed ORDER BY id;
SELECT id, x, y FROM t_lwu_intermediate_completed PREWHERE x > 0 ORDER BY id;
SELECT id, x, y FROM t_lwu_intermediate_completed PREWHERE y > 0 ORDER BY id;

-- In row 1, `y` keeps its `DEFAULT` and reads `b` evaluated from the patched `a`.
UPDATE t_lwu_intermediate_completed SET a = 4 WHERE id = 1;
SELECT id, x, y FROM t_lwu_intermediate_completed PREWHERE x > 0 ORDER BY id;
SELECT id, x, y FROM t_lwu_intermediate_completed ORDER BY id;

DROP TABLE t_lwu_intermediate_completed;
