-- A missing `DEFAULT` column reads a missing column `a` that has no `DEFAULT` of its own. A lightweight `UPDATE` of `a`
-- must give the dependent the same value as the equivalent heavy mutation, whether `a` is selected or not.
-- A missing sort-key column reading `a` keeps the value its `DEFAULT` gave, whether `a` is selected or not.

SET allow_experimental_lightweight_update = 1;
-- Disable force_primary_key_reverse_order: `ALTER TABLE ... MODIFY ORDER BY` cannot express `DESC`, so it would change the direction of a forced descending key
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_lwu_no_default_v1;
DROP TABLE IF EXISTS t_lwu_no_default_v2;
DROP TABLE IF EXISTS t_heavy_no_default;

CREATE TABLE t_lwu_no_default_v1 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v1';
CREATE TABLE t_lwu_no_default_v2 (id UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';
CREATE TABLE t_heavy_no_default (id UInt32) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_lwu_no_default_v1 VALUES (0), (1);
INSERT INTO t_lwu_no_default_v2 VALUES (0), (1);
INSERT INTO t_heavy_no_default VALUES (0), (1);

SYSTEM STOP MERGES t_lwu_no_default_v1;
SYSTEM STOP MERGES t_lwu_no_default_v2;

ALTER TABLE t_lwu_no_default_v1 ADD COLUMN a UInt32;
ALTER TABLE t_lwu_no_default_v2 ADD COLUMN a UInt32;
ALTER TABLE t_heavy_no_default ADD COLUMN a UInt32;

ALTER TABLE t_lwu_no_default_v1 ADD COLUMN z UInt32 DEFAULT a + 100;
ALTER TABLE t_lwu_no_default_v2 ADD COLUMN z UInt32 DEFAULT a + 100;
ALTER TABLE t_heavy_no_default ADD COLUMN z UInt32 DEFAULT a + 100;

UPDATE t_lwu_no_default_v1 SET a = 5 WHERE id = 0;
UPDATE t_lwu_no_default_v2 SET a = 5 WHERE id = 0;
ALTER TABLE t_heavy_no_default UPDATE a = 5 WHERE id = 0 SETTINGS mutations_sync = 2;

SELECT 'heavy';
SELECT a, z FROM t_heavy_no_default ORDER BY id;
SELECT z FROM t_heavy_no_default ORDER BY id;

SELECT 'v1';
SELECT a, z FROM t_lwu_no_default_v1 ORDER BY id;
SELECT z FROM t_lwu_no_default_v1 ORDER BY id;
SELECT id FROM t_lwu_no_default_v1 WHERE z = 105 ORDER BY id;

SELECT 'v2';
SELECT a, z FROM t_lwu_no_default_v2 ORDER BY id;
SELECT z FROM t_lwu_no_default_v2 ORDER BY id;
SELECT id FROM t_lwu_no_default_v2 WHERE z = 105 ORDER BY id;

DROP TABLE t_lwu_no_default_v1;
DROP TABLE t_lwu_no_default_v2;
DROP TABLE t_heavy_no_default;

DROP TABLE IF EXISTS t_lwu_key_no_default;

CREATE TABLE t_lwu_key_no_default (id UInt32, suffix UInt32) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0, patch_parts_version = 'v2';

INSERT INTO t_lwu_key_no_default VALUES (0, 0), (0, 1);
SYSTEM STOP MERGES t_lwu_key_no_default;

ALTER TABLE t_lwu_key_no_default ADD COLUMN a UInt32;
ALTER TABLE t_lwu_key_no_default ADD COLUMN k UInt32, MODIFY ORDER BY (id, k);
ALTER TABLE t_lwu_key_no_default MODIFY COLUMN k UInt32 DEFAULT a + 100;
ALTER TABLE t_lwu_key_no_default ADD COLUMN z UInt32 DEFAULT a + 1000;

UPDATE t_lwu_key_no_default SET a = 10 WHERE suffix = 0;

SELECT 'sort key';
SELECT suffix, a, k, z FROM t_lwu_key_no_default ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 1;
SELECT suffix, a, k, z FROM t_lwu_key_no_default ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 0;
SELECT suffix, k, z FROM t_lwu_key_no_default ORDER BY id, k, suffix SETTINGS optimize_read_in_order = 1;
SELECT suffix, z FROM t_lwu_key_no_default ORDER BY suffix;

DROP TABLE t_lwu_key_no_default;
