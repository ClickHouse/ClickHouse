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
-- `PREWHERE` keeps the throwing `DEFAULT` of `x` away from the row `id = 0`, regardless of `optimize_move_to_prewhere`.
SELECT id, x, z FROM t_lwu_lambda_formal PREWHERE id = 1;

DROP TABLE t_lwu_lambda_formal;

-- The same with a lambda reading a field of its tuple formal: `x.a` is a field of the formal, not the table subcolumn `x.a`.

DROP TABLE IF EXISTS t_lwu_lambda_formal_tuple;

CREATE TABLE t_lwu_lambda_formal_tuple (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_lambda_formal_tuple VALUES (0), (1);
SYSTEM STOP MERGES t_lwu_lambda_formal_tuple;

ALTER TABLE t_lwu_lambda_formal_tuple ADD COLUMN x Tuple(a UInt32) DEFAULT tuple(intDiv(100, id));
UPDATE t_lwu_lambda_formal_tuple SET x = tuple(7) WHERE id = 1;
ALTER TABLE t_lwu_lambda_formal_tuple ADD COLUMN z Array(UInt32) DEFAULT arrayMap(x -> x.a + 1, CAST([tuple(1)], 'Array(Tuple(a UInt32))'));

SELECT id, z FROM t_lwu_lambda_formal_tuple ORDER BY id;
SELECT z FROM t_lwu_lambda_formal_tuple ORDER BY z;
SELECT id, x.a, z FROM t_lwu_lambda_formal_tuple PREWHERE id = 1;

DROP TABLE t_lwu_lambda_formal_tuple;

-- An alias declared inside a lambda does not hide the table column of the same name read outside of the lambda.

DROP TABLE IF EXISTS t_lwu_lambda_alias;

CREATE TABLE t_lwu_lambda_alias (id UInt32, a UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_lambda_alias VALUES (0, 5), (1, 7);
SYSTEM STOP MERGES t_lwu_lambda_alias;

ALTER TABLE t_lwu_lambda_alias ADD COLUMN z UInt32 DEFAULT arraySum(arrayMap(v -> (v + 1 AS a), [1])) + a;

SELECT id, z FROM t_lwu_lambda_alias ORDER BY id;
SELECT id, a, z FROM t_lwu_lambda_alias ORDER BY id;
UPDATE t_lwu_lambda_alias SET a = 10 WHERE id = 1;
SELECT id, z FROM t_lwu_lambda_alias ORDER BY id;
SELECT id, a, z FROM t_lwu_lambda_alias ORDER BY id;

DROP TABLE t_lwu_lambda_alias;
