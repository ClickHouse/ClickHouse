-- A `DEFAULT` with a lambda whose formal parameter has the name of a table column must not read that column:
-- `z` never reads `x`, so the `DEFAULT` of `x`, which throws for `id = 0`, must not be evaluated.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_lambda_formal;

CREATE TABLE t_lwu_lambda_formal (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_lambda_formal VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_lambda_formal;

ALTER TABLE t_lwu_lambda_formal ADD COLUMN x UInt32 DEFAULT intDiv(100, id);
UPDATE t_lwu_lambda_formal SET x = 7 WHERE id = 1;
ALTER TABLE t_lwu_lambda_formal ADD COLUMN z Array(UInt32) DEFAULT arrayMap(x -> x + 1, [1]);

SELECT id, z FROM t_lwu_lambda_formal ORDER BY id;
SELECT z FROM t_lwu_lambda_formal ORDER BY z;
SELECT id, x, z FROM t_lwu_lambda_formal WHERE id = 1;

DROP TABLE t_lwu_lambda_formal;
