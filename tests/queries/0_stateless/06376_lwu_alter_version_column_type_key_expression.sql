-- The version column is an argument of a sorting key expression. After the ALTER parts store it in different types,
-- so patches are applied over the key elements before that expression.

SET enable_lightweight_update = 1, apply_patch_parts = 1;
SET mutations_sync = 0, alter_sync = 0;

DROP TABLE IF EXISTS t_lwu_ver_expr SYNC;

CREATE TABLE t_lwu_ver_expr (id UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) PRIMARY KEY tuple() ORDER BY (multiIf(ver > 100, ver, 0), id)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', apply_patches_on_merge = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_lwu_ver_expr SELECT number, number, 1, number % 200 + 1 FROM numbers(1000);
SYSTEM STOP MERGES t_lwu_ver_expr;

-- Both the main part and the patch have the old type.
UPDATE t_lwu_ver_expr SET v = 0 WHERE id % 10 = 0;
ALTER TABLE t_lwu_ver_expr MODIFY COLUMN ver UInt32;
SELECT count(), sum(v) FROM t_lwu_ver_expr;

-- A patch in the new type over main parts of both types.
INSERT INTO t_lwu_ver_expr SELECT number + 1000, 1, 1, 300 FROM numbers(100);
UPDATE t_lwu_ver_expr SET v = 2 WHERE id % 20 = 5;
SELECT count(), sum(v) FROM t_lwu_ver_expr;

-- The mutation of the ALTER applies the patches as well.
SYSTEM START MERGES t_lwu_ver_expr;
ALTER TABLE t_lwu_ver_expr UPDATE v = v WHERE 0 SETTINGS mutations_sync = 2;
OPTIMIZE TABLE t_lwu_ver_expr FINAL;
SELECT count(), sum(v) FROM t_lwu_ver_expr SETTINGS apply_patch_parts = 0;

DROP TABLE t_lwu_ver_expr SYNC;

-- The value of the hash depends on the type of its argument. Merges stay stopped: the ALTER breaks the order of such a key.
CREATE TABLE t_lwu_ver_expr (id UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) ORDER BY (sipHash64(ver), id)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', min_bytes_for_wide_part = 0, index_granularity = 8,
         use_primary_key_cache = 0, prewarm_primary_key_cache = 0;

INSERT INTO t_lwu_ver_expr SELECT number, number, 1, number % 200 + 1 FROM numbers(1000);
SYSTEM STOP MERGES t_lwu_ver_expr;

UPDATE t_lwu_ver_expr SET v = 0 WHERE id % 10 = 0;
ALTER TABLE t_lwu_ver_expr MODIFY COLUMN ver UInt32;
SELECT count(), sum(v) FROM t_lwu_ver_expr;

UPDATE t_lwu_ver_expr SET v = 2 WHERE id % 20 = 5;
SELECT count(), sum(v) FROM t_lwu_ver_expr;

DROP TABLE t_lwu_ver_expr SYNC;

-- A key column before the expression. 06375 checks that it still narrows the read.
CREATE TABLE t_lwu_ver_expr (k UInt64, v UInt64, sign Int8, ver UInt8)
ENGINE = VersionedCollapsingMergeTree(sign, ver) PRIMARY KEY k ORDER BY (k, toString(ver))
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1,
         patch_parts_version = 'v2', apply_patches_on_merge = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_lwu_ver_expr SELECT intDiv(number, 100), number, 1, number % 200 + 1 FROM numbers(1000);
SYSTEM STOP MERGES t_lwu_ver_expr;

UPDATE t_lwu_ver_expr SET v = 0 WHERE v % 10 = 0;
ALTER TABLE t_lwu_ver_expr MODIFY COLUMN ver UInt32;
SELECT count(), sum(v) FROM t_lwu_ver_expr;

SYSTEM START MERGES t_lwu_ver_expr;
ALTER TABLE t_lwu_ver_expr UPDATE v = v WHERE 0 SETTINGS mutations_sync = 2;
OPTIMIZE TABLE t_lwu_ver_expr FINAL;
SELECT count(), sum(v) FROM t_lwu_ver_expr SETTINGS apply_patch_parts = 0;

DROP TABLE t_lwu_ver_expr SYNC;
