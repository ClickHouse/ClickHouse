-- A column that the part does not store is filled from the default frozen by a pending `ALTER MODIFY COLUMN`, in the
-- previous type, and a patch part in the previous type updates it before the conversion to the new type.

SET enable_lightweight_update = 1, apply_patch_parts = 1, apply_mutations_on_fly = 0, freeze_column_defaults_on_alter = 1;

DROP TABLE IF EXISTS t_frozen_patch;

SELECT '-- Compact part, Nullable(String) to Array';
CREATE TABLE t_frozen_patch (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_frozen_patch VALUES (1), (2), (3);
SYSTEM STOP MERGES t_frozen_patch;
ALTER TABLE t_frozen_patch ADD COLUMN c Nullable(String) DEFAULT '[9]';
UPDATE t_frozen_patch SET c = '[5,6]' WHERE id = 1;
ALTER TABLE t_frozen_patch MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT id, c FROM t_frozen_patch ORDER BY id;
SELECT id, c.size0 FROM t_frozen_patch ORDER BY id;
SELECT id, c, c.size0 FROM t_frozen_patch ORDER BY id;
SELECT sum(length(c)) FROM t_frozen_patch SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_frozen_patch;

SELECT '-- Wide part, String to Array';
CREATE TABLE t_frozen_patch (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_patch VALUES (1), (2), (3);
SYSTEM STOP MERGES t_frozen_patch;
ALTER TABLE t_frozen_patch ADD COLUMN c String DEFAULT '[9]';
UPDATE t_frozen_patch SET c = '[5,6]' WHERE id = 1;
ALTER TABLE t_frozen_patch MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT id, c, c.size0 FROM t_frozen_patch ORDER BY id;
DROP TABLE t_frozen_patch;

SELECT '-- Wide part, String to Tuple';
CREATE TABLE t_frozen_patch (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_frozen_patch VALUES (1), (2), (3);
SYSTEM STOP MERGES t_frozen_patch;
ALTER TABLE t_frozen_patch ADD COLUMN c String DEFAULT '(3,\'z\')';
UPDATE t_frozen_patch SET c = '(5,\'x\')' WHERE id = 1;
ALTER TABLE t_frozen_patch MODIFY COLUMN c Tuple(x UInt8, y String) DEFAULT (7, 'd') SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT id, c, c.x FROM t_frozen_patch ORDER BY id;
DROP TABLE t_frozen_patch;
