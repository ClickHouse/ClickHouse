-- The alias of a lambda names a callable and does not hide a table column of the same name:
-- `z` reads the stored column `a` in addition to calling the lambda `a`.

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_lwu_lambda_alias_keeps_column;

CREATE TABLE t_lwu_lambda_alias_keeps_column (id UInt32, a UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_lambda_alias_keeps_column VALUES (0, 5), (1, 7);
SYSTEM STOP MERGES t_lwu_lambda_alias_keeps_column;

ALTER TABLE t_lwu_lambda_alias_keeps_column ADD COLUMN z UInt32 DEFAULT arraySum(arrayMap((v -> v + 1) AS a, [1])) + a;

SELECT id, z FROM t_lwu_lambda_alias_keeps_column ORDER BY id;
SELECT id, a, z FROM t_lwu_lambda_alias_keeps_column ORDER BY id;

-- With a patch, `z` reads the patched value of `a`.
UPDATE t_lwu_lambda_alias_keeps_column SET a = 10 WHERE id = 1;
SELECT id, z FROM t_lwu_lambda_alias_keeps_column ORDER BY id;
SELECT id, a, z FROM t_lwu_lambda_alias_keeps_column ORDER BY id;

DROP TABLE t_lwu_lambda_alias_keeps_column;
