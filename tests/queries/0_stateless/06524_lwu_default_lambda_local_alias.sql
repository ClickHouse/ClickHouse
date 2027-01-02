-- An alias declared inside a lambda hides a table column of the same name only in the body of that lambda:
-- `z` reads the local `x`, not the column `x`, so the `DEFAULT` of `x`, which throws for `id = 0`, must not be evaluated.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_lambda_local_alias;

CREATE TABLE t_lwu_lambda_local_alias (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_lambda_local_alias VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_lambda_local_alias;

ALTER TABLE t_lwu_lambda_local_alias ADD COLUMN x UInt32 DEFAULT intDiv(100, id);
UPDATE t_lwu_lambda_local_alias SET x = 7 WHERE id = 1;
ALTER TABLE t_lwu_lambda_local_alias ADD COLUMN z Array(UInt32) DEFAULT arrayMap(v -> tuple(v + 1 AS x, x + 1).2, [1]);

SELECT id, z FROM t_lwu_lambda_local_alias ORDER BY id;
SELECT z FROM t_lwu_lambda_local_alias ORDER BY z;

-- Outside of the lambda, `x` is the column: `w` reads its patched value.
ALTER TABLE t_lwu_lambda_local_alias ADD COLUMN w UInt32 DEFAULT arraySum(arrayMap(v -> tuple(v + 1 AS x, x + 1).2, [1])) + x;
SELECT id, w FROM t_lwu_lambda_local_alias PREWHERE id = 1;

DROP TABLE t_lwu_lambda_local_alias;
