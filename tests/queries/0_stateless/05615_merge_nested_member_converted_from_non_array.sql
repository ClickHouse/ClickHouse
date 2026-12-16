-- A part that stores a Nested member as `String` while the table says `Array` (a killed `MODIFY COLUMN`) must not be merged
-- under the sizes the other members share: the merge fails instead of emptying or shifting their arrays.

SET mutations_sync = 0, alter_sync = 0;

SELECT '-- wide part, a member added after the conversion of a lone member';
DROP TABLE IF EXISTS t_added;
CREATE TABLE t_added (id UInt64, `n.x` String)
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_added VALUES (0, '[7]'), (1, '[]');
SYSTEM STOP MERGES t_added;
ALTER TABLE t_added MODIFY COLUMN `n.x` Array(UInt64);
KILL MUTATION WHERE database = currentDatabase() AND table = 't_added' SYNC FORMAT Null;
ALTER TABLE t_added ADD COLUMN `n.a` Array(UInt64);
INSERT INTO t_added VALUES (2, [4], [4]);
SYSTEM START MERGES t_added;
OPTIMIZE TABLE t_added FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT id, n.x, n.a FROM t_added ORDER BY id;

SELECT '-- wide part, vertical merge settings, a member added after the conversion of a lone member';
DROP TABLE IF EXISTS t_added_vertical;
CREATE TABLE t_added_vertical (id UInt64, `n.x` String)
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0;
INSERT INTO t_added_vertical VALUES (0, '[7]'), (1, '[]');
SYSTEM STOP MERGES t_added_vertical;
ALTER TABLE t_added_vertical MODIFY COLUMN `n.x` Array(UInt64);
KILL MUTATION WHERE database = currentDatabase() AND table = 't_added_vertical' SYNC FORMAT Null;
ALTER TABLE t_added_vertical ADD COLUMN `n.a` Array(UInt64);
INSERT INTO t_added_vertical VALUES (2, [4], [4]);
SYSTEM START MERGES t_added_vertical;
OPTIMIZE TABLE t_added_vertical FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT id, n.x, n.a FROM t_added_vertical ORDER BY id;

SELECT '-- converted member stored only in a patch part, the other member dropped in the same ALTER and added back';
DROP TABLE IF EXISTS t_patch_dropped;
CREATE TABLE t_patch_dropped (id UInt64, `n.a` Array(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 1;
INSERT INTO t_patch_dropped VALUES (0, [1, 2]), (1, [3]);
ALTER TABLE t_patch_dropped ADD COLUMN `n.x` String AFTER id SETTINGS alter_sync = 2;
SYSTEM STOP MERGES t_patch_dropped;
UPDATE t_patch_dropped SET `n.x` = '[7]' WHERE 1 SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_patch_dropped DROP COLUMN `n.a`, MODIFY COLUMN `n.x` Array(UInt64);
KILL MUTATION WHERE database = currentDatabase() AND table = 't_patch_dropped' SYNC FORMAT Null;
ALTER TABLE t_patch_dropped ADD COLUMN `n.a` Array(UInt64);
SYSTEM START MERGES t_patch_dropped;
OPTIMIZE TABLE t_patch_dropped FINAL; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT id, n.x, n.a FROM t_patch_dropped ORDER BY id;

SELECT '-- control: share_nested_offsets = 0';
DROP TABLE IF EXISTS t_no_shared_offsets;
CREATE TABLE t_no_shared_offsets (id UInt64, `n.x` String, `n.a` Array(UInt64), `n.c` Array(String))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_vertical_merge_algorithm = 0;
INSERT INTO t_no_shared_offsets VALUES (0, '[]', [1, 2], ['p', 'q']), (1, '[]', [3], ['r']);
SYSTEM STOP MERGES t_no_shared_offsets;
ALTER TABLE t_no_shared_offsets MODIFY COLUMN `n.x` Array(UInt64);
KILL MUTATION WHERE database = currentDatabase() AND table = 't_no_shared_offsets' SYNC FORMAT Null;
INSERT INTO t_no_shared_offsets VALUES (2, [4], [4], ['s']);
SYSTEM START MERGES t_no_shared_offsets;
OPTIMIZE TABLE t_no_shared_offsets FINAL;
SELECT id, n.a, n.c, n.x FROM t_no_shared_offsets ORDER BY id;

SELECT '-- control: ordinary Nested table keeps the vertical merge';
DROP TABLE IF EXISTS t_vertical_normal;
CREATE TABLE t_vertical_normal (id UInt64, `n.x` Array(UInt64), `n.a` Array(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1, vertical_merge_algorithm_min_bytes_to_activate = 0;
INSERT INTO t_vertical_normal VALUES (0, [1, 2], [3, 4]);
INSERT INTO t_vertical_normal VALUES (1, [5], [6]);
OPTIMIZE TABLE t_vertical_normal FINAL;
SELECT id, n.x, n.a FROM t_vertical_normal ORDER BY id;

SELECT '-- merge outcomes';
SYSTEM FLUSH LOGS part_log;
SELECT table, countIf(error = 190) > 0 AS failed, countIf(error = 0) > 0 AS merged, countIf(merge_algorithm = 'Vertical') > 0 AS vertical
FROM system.part_log WHERE database = currentDatabase() AND event_type = 'MergeParts' GROUP BY table ORDER BY table;

DROP TABLE t_added;
DROP TABLE t_added_vertical;
DROP TABLE t_no_shared_offsets;
DROP TABLE t_patch_dropped;
DROP TABLE t_vertical_normal;
