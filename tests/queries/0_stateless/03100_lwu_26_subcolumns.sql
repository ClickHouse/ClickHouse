DROP TABLE IF EXISTS t_lwu_subcolumns;

SET enable_lightweight_update = 1;

CREATE TABLE t_lwu_subcolumns(data JSON, arr Array(UInt32), n Nullable(String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_lwu_subcolumns VALUES ('{"a": 1, "b": "foo"}', [1, 2, 3, 4], NULL);

UPDATE t_lwu_subcolumns SET data = '{"a": "qqww", "c": 2}' WHERE 1;
UPDATE t_lwu_subcolumns SET arr = [100, 200], n = 'aaa' WHERE 1;

SET apply_patch_parts = 0;

SELECT * FROM t_lwu_subcolumns;
SELECT data.a, data.b, data.c FROM t_lwu_subcolumns;
SELECT arr.size0 FROM t_lwu_subcolumns;
SELECT n.null FROM t_lwu_subcolumns;

SET apply_patch_parts = 1;

SELECT * FROM t_lwu_subcolumns;
SELECT data.a, data.b, data.c FROM t_lwu_subcolumns;
SELECT arr.size0 FROM t_lwu_subcolumns;
SELECT n.null FROM t_lwu_subcolumns;

SET optimize_throw_if_noop = 1;
OPTIMIZE TABLE t_lwu_subcolumns FINAL;

SET apply_patch_parts = 0;

SELECT * FROM t_lwu_subcolumns;
SELECT data.a, data.b, data.c FROM t_lwu_subcolumns;
SELECT arr.size0 FROM t_lwu_subcolumns;
SELECT n.null FROM t_lwu_subcolumns;

DROP TABLE t_lwu_subcolumns;

-- Subcolumns that only the new type of a pending `ALTER MODIFY COLUMN` has, of a column the part does not store, updated
-- by a patch part in the old type.
SET apply_patch_parts = 1;
SET apply_mutations_on_fly = 0;
-- The rows that the part does not store follow the new DEFAULT here, see `06581_frozen_column_defaults_patch_parts` for the frozen one.
SET freeze_column_defaults_on_alter = 0;

DROP TABLE IF EXISTS t_lwu_subcolumns_arr;
DROP TABLE IF EXISTS t_lwu_subcolumns_arr_wide;
DROP TABLE IF EXISTS t_lwu_subcolumns_null;
DROP TABLE IF EXISTS t_lwu_subcolumns_tuple;
DROP TABLE IF EXISTS t_lwu_subcolumns_variant;
DROP TABLE IF EXISTS t_lwu_subcolumns_json;
DROP TABLE IF EXISTS t_lwu_subcolumns_stored;
DROP TABLE IF EXISTS t_lwu_subcolumns_on_fly;

CREATE TABLE t_lwu_subcolumns_arr (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_lwu_subcolumns_arr VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_arr;
ALTER TABLE t_lwu_subcolumns_arr ADD COLUMN c Nullable(String) DEFAULT '[9]';
UPDATE t_lwu_subcolumns_arr SET c = '[5,6]' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_arr MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'arr', id, c, c.size0 FROM t_lwu_subcolumns_arr ORDER BY id;
SELECT 'arr', sum(length(c)) FROM t_lwu_subcolumns_arr SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'arr', id FROM t_lwu_subcolumns_arr WHERE c.size0 = 2;

CREATE TABLE t_lwu_subcolumns_arr_wide (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_lwu_subcolumns_arr_wide VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_arr_wide;
ALTER TABLE t_lwu_subcolumns_arr_wide ADD COLUMN c String DEFAULT '[9]';
UPDATE t_lwu_subcolumns_arr_wide SET c = '[5,6]' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_arr_wide MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'arr_wide', id, c, c.size0 FROM t_lwu_subcolumns_arr_wide ORDER BY id;
SELECT 'arr_wide', sum(length(c)) FROM t_lwu_subcolumns_arr_wide SETTINGS optimize_functions_to_subcolumns = 1;

CREATE TABLE t_lwu_subcolumns_null (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_lwu_subcolumns_null VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_null;
ALTER TABLE t_lwu_subcolumns_null ADD COLUMN c String;
UPDATE t_lwu_subcolumns_null SET c = 'x' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_null MODIFY COLUMN c Nullable(String) DEFAULT NULL SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'null', id, c, c.null FROM t_lwu_subcolumns_null ORDER BY id;
SELECT 'null', countIf(isNull(c)) FROM t_lwu_subcolumns_null SETTINGS optimize_functions_to_subcolumns = 1;

CREATE TABLE t_lwu_subcolumns_tuple (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_lwu_subcolumns_tuple VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_tuple;
ALTER TABLE t_lwu_subcolumns_tuple ADD COLUMN c String DEFAULT '(0,\'\')';
UPDATE t_lwu_subcolumns_tuple SET c = '(5,\'x\')' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_tuple MODIFY COLUMN c Tuple(x UInt8, y String) DEFAULT (7, 'd') SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'tuple', id, c.x FROM t_lwu_subcolumns_tuple ORDER BY id;

CREATE TABLE t_lwu_subcolumns_variant (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_lwu_subcolumns_variant VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_variant;
ALTER TABLE t_lwu_subcolumns_variant ADD COLUMN c String DEFAULT 'abc';
UPDATE t_lwu_subcolumns_variant SET c = 'u' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_variant MODIFY COLUMN c Variant(String, UInt64) DEFAULT 'abc' SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'variant', id, c.String FROM t_lwu_subcolumns_variant ORDER BY id;

CREATE TABLE t_lwu_subcolumns_json (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;
INSERT INTO t_lwu_subcolumns_json VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_json;
ALTER TABLE t_lwu_subcolumns_json ADD COLUMN c String DEFAULT '{}';
UPDATE t_lwu_subcolumns_json SET c = '{"k":42}' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_json MODIFY COLUMN c JSON DEFAULT '{}' SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'json', id, c.k FROM t_lwu_subcolumns_json ORDER BY id;

-- The part stores the column: the subcolumn is extracted from the patched column, an old NULL becomes the DEFAULT.
CREATE TABLE t_lwu_subcolumns_stored (id UInt64, c Nullable(String) DEFAULT '[9]') ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_lwu_subcolumns_stored (id) VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_stored;
UPDATE t_lwu_subcolumns_stored SET c = '[5,6]' WHERE id = 1;
UPDATE t_lwu_subcolumns_stored SET c = NULL WHERE id = 2;
ALTER TABLE t_lwu_subcolumns_stored MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'stored', id, c, c.size0 FROM t_lwu_subcolumns_stored ORDER BY id;
SELECT 'stored', id, c.size0 FROM t_lwu_subcolumns_stored ORDER BY id;

-- The subcolumn is extracted from the column of an on-fly mutation step, which is newer than the patch.
CREATE TABLE t_lwu_subcolumns_on_fly (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';
INSERT INTO t_lwu_subcolumns_on_fly VALUES (1), (2), (3);
SYSTEM STOP MERGES t_lwu_subcolumns_on_fly;
ALTER TABLE t_lwu_subcolumns_on_fly ADD COLUMN c String DEFAULT '[7]';
UPDATE t_lwu_subcolumns_on_fly SET c = '[5,6]' WHERE id = 1;
ALTER TABLE t_lwu_subcolumns_on_fly UPDATE c = '[1,2,3]' WHERE id = 1 SETTINGS alter_update_mode = 'heavy', mutations_sync = 0;
ALTER TABLE t_lwu_subcolumns_on_fly MODIFY COLUMN c Array(UInt8) DEFAULT [7] SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT 'on fly', id, c, c.size0 FROM t_lwu_subcolumns_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1;
SELECT 'on fly', id, c.size0 FROM t_lwu_subcolumns_on_fly ORDER BY id SETTINGS apply_mutations_on_fly = 1;

DROP TABLE t_lwu_subcolumns_arr;
DROP TABLE t_lwu_subcolumns_arr_wide;
DROP TABLE t_lwu_subcolumns_null;
DROP TABLE t_lwu_subcolumns_tuple;
DROP TABLE t_lwu_subcolumns_variant;
DROP TABLE t_lwu_subcolumns_json;
DROP TABLE t_lwu_subcolumns_stored;
DROP TABLE t_lwu_subcolumns_on_fly;
