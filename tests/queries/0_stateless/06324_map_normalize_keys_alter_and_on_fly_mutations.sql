-- Regression tests for Map key subcolumn reads across unfinished ALTER MODIFY COLUMN (#142697)
-- and pending on-fly ALTER UPDATE mutations (#118718), especially on `basic` + `map_normalize_keys = 1`.

SET use_query_condition_cache = 0;

SELECT '=== 1. Pending key-type ALTER (Wide & Compact, mixed parts, PREWHERE) ===';

DROP TABLE IF EXISTS t_map_alter_wide;
CREATE TABLE t_map_alter_wide (id UInt64, m Map(Int64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_alter_wide;
INSERT INTO t_map_alter_wide VALUES (1, {2: 42});
ALTER TABLE t_map_alter_wide MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
INSERT INTO t_map_alter_wide VALUES (2, {'02': 99, '2': 7});

SELECT 'wide_opt1', id, m['02'], m['+2'], m['2'] FROM t_map_alter_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'wide_opt0', id, m['02'], m['+2'], m['2'] FROM t_map_alter_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'wide_pw_hit', id, m['02'], m['2'] FROM t_map_alter_wide WHERE m['2'] = 42 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
SELECT 'wide_pw_miss', count() FROM t_map_alter_wide WHERE m['02'] = 42 SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
DROP TABLE t_map_alter_wide;

DROP TABLE IF EXISTS t_map_alter_compact;
CREATE TABLE t_map_alter_compact (id UInt64, m Map(Int64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

SYSTEM STOP MERGES t_map_alter_compact;
INSERT INTO t_map_alter_compact VALUES (1, {2: 42});
ALTER TABLE t_map_alter_compact MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT 'compact_opt1', m['02'], m['+2'], m['2'] FROM t_map_alter_compact SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'compact_opt0', m['02'], m['+2'], m['2'] FROM t_map_alter_compact SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'compact_pw_miss', count() FROM t_map_alter_compact WHERE m['02'] = 42 SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
DROP TABLE t_map_alter_compact;

SELECT '=== 2. Pending value-type ALTER (Wide, Compact, Nullable, missing-column marker) ===';

DROP TABLE IF EXISTS t_map_val_alter;
CREATE TABLE t_map_val_alter (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_missing_columns',
    skip_empty_columns_on_insert = 1,
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_val_alter;
INSERT INTO t_map_val_alter VALUES (1, {'a': 42});
INSERT INTO t_map_val_alter VALUES (2, {});
ALTER TABLE t_map_val_alter MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT 'val_str_opt1', id, concat('[', m['a'], ']'), concat('[', m['b'], ']') FROM t_map_val_alter ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'val_str_opt0', id, concat('[', m['a'], ']'), concat('[', m['b'], ']') FROM t_map_val_alter ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_map_val_alter;

DROP TABLE IF EXISTS t_map_val_nullable;
CREATE TABLE t_map_val_nullable (m Map(String, UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

SYSTEM STOP MERGES t_map_val_nullable;
INSERT INTO t_map_val_nullable VALUES ({'a': 42});
ALTER TABLE t_map_val_nullable MODIFY COLUMN m Map(String, Nullable(UInt64)) SETTINGS alter_sync = 0;

SELECT 'val_null_opt1', m['a'], m['b'], isNull(m['b']) FROM t_map_val_nullable SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'val_null_opt0', m['a'], m['b'], isNull(m['b']) FROM t_map_val_nullable SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_map_val_nullable;

SELECT '=== 3. Pending on-fly ALTER UPDATE (Wide & Compact, WHERE/PREWHERE, chained, RENAME, MATERIALIZED) ===';

DROP TABLE IF EXISTS t_map_update_wide;
CREATE TABLE t_map_update_wide (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_update_wide;
INSERT INTO t_map_update_wide VALUES (1, {'a': 42}), (2, {'a': 10});
ALTER TABLE t_map_update_wide UPDATE m = map('a', toUInt64(88)) WHERE id = 1 SETTINGS mutations_sync = 0;

SELECT 'upd_wide_opt1', id, m['a'] FROM t_map_update_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'upd_wide_opt0', id, m['a'] FROM t_map_update_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
SELECT 'upd_wide_pw_hit', id FROM t_map_update_wide WHERE m['a'] = 88 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1, optimize_move_to_prewhere = 1;
SELECT 'upd_wide_pw_miss', count() FROM t_map_update_wide WHERE m['a'] = 42 SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1, optimize_move_to_prewhere = 1;
SELECT 'upd_wide_pw_id', id, m['a'] FROM t_map_update_wide PREWHERE id = 1 SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;

ALTER TABLE t_map_update_wide UPDATE m = map('a', m['a'] + 5) WHERE m['a'] = 88 SETTINGS mutations_sync = 0;
SELECT 'upd_chain_opt1', id, m['a'] FROM t_map_update_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'upd_chain_opt0', id, m['a'] FROM t_map_update_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_update_wide;

DROP TABLE IF EXISTS t_map_update_compact;
CREATE TABLE t_map_update_compact (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

SYSTEM STOP MERGES t_map_update_compact;
INSERT INTO t_map_update_compact VALUES (1, {'a': 42});
ALTER TABLE t_map_update_compact UPDATE m = map('a', toUInt64(88)) WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'upd_compact_opt1', m['a'] FROM t_map_update_compact SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'upd_compact_opt0', m['a'] FROM t_map_update_compact SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_update_compact;

DROP TABLE IF EXISTS t_map_rename_upd;
CREATE TABLE t_map_rename_upd (id UInt64, m1 Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_rename_upd;
INSERT INTO t_map_rename_upd VALUES (1, {'a': 42});
ALTER TABLE t_map_rename_upd RENAME COLUMN m1 TO m2 SETTINGS alter_sync = 0;
ALTER TABLE t_map_rename_upd UPDATE m2 = map('a', toUInt64(99)) WHERE 1 SETTINGS mutations_sync = 0;

SELECT 'rename_upd_opt1', m2['a'] FROM t_map_rename_upd SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'rename_upd_opt0', m2['a'] FROM t_map_rename_upd SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_rename_upd;

DROP TABLE IF EXISTS t_map_mat_upd;
CREATE TABLE t_map_mat_upd (id UInt64, v UInt64, m Map(String, UInt64) MATERIALIZED map('a', v))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_mat_upd;
INSERT INTO t_map_mat_upd (id, v) VALUES (1, 42);
ALTER TABLE t_map_mat_upd UPDATE v = 99 WHERE id = 1 SETTINGS mutations_sync = 0;

SELECT 'mat_upd_opt1', m['a'] FROM t_map_mat_upd SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'mat_upd_opt0', m['a'] FROM t_map_mat_upd SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_mat_upd;

SELECT '=== 4. Combined pending UPDATE + MODIFY COLUMN, patch parts, and with_buckets ===';

DROP TABLE IF EXISTS t_map_combo;
CREATE TABLE t_map_combo (id UInt64, m Map(Int64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_combo;
INSERT INTO t_map_combo VALUES (1, {2: 42});
ALTER TABLE t_map_combo UPDATE m = map(toInt64(2), toUInt64(88)) WHERE id = 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_map_combo MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT 'combo_opt1', m['02'], m['+2'], m['2'] FROM t_map_combo SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'combo_opt0', m['02'], m['+2'], m['2'] FROM t_map_combo SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_combo;

DROP TABLE IF EXISTS t_map_patch;
CREATE TABLE t_map_patch (id UInt64, m Map(Int64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_patch;
INSERT INTO t_map_patch VALUES (1, {2: 42});
UPDATE t_map_patch SET m = map(toInt64(2), toUInt64(77)) WHERE id = 1 SETTINGS allow_experimental_lightweight_update = 1;
ALTER TABLE t_map_patch MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT 'patch_alter_opt1', m['02'], m['+2'], m['2'] FROM t_map_patch SETTINGS optimize_functions_to_subcolumns = 1, apply_patch_parts = 1;
SELECT 'patch_alter_opt0', m['02'], m['+2'], m['2'] FROM t_map_patch SETTINGS optimize_functions_to_subcolumns = 0, apply_patch_parts = 1;
DROP TABLE t_map_patch;

DROP TABLE IF EXISTS t_map_patch_mut;
CREATE TABLE t_map_patch_mut (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_patch_mut;
INSERT INTO t_map_patch_mut VALUES (1, {'a': 1}), (2, {'a': 10});
UPDATE t_map_patch_mut SET m = map('a', toUInt64(2)) WHERE id = 1 SETTINGS allow_experimental_lightweight_update = 1;
ALTER TABLE t_map_patch_mut UPDATE m = map('a', toUInt64(3)) WHERE id = 1 SETTINGS mutations_sync = 0;

SELECT 'patch_mut_opt1', id, m['a'] FROM t_map_patch_mut ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1, apply_patch_parts = 1;
SELECT 'patch_mut_opt0', id, m['a'] FROM t_map_patch_mut ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1, apply_patch_parts = 1;
DROP TABLE t_map_patch_mut;

DROP TABLE IF EXISTS t_map_mut_patch;
CREATE TABLE t_map_mut_patch (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_mut_patch;
INSERT INTO t_map_mut_patch VALUES (1, {'a': 1}), (2, {'a': 10});
ALTER TABLE t_map_mut_patch UPDATE m = map('a', toUInt64(2)) WHERE 1 SETTINGS mutations_sync = 0;
UPDATE t_map_mut_patch SET m = map('a', toUInt64(3)) WHERE id = 1 SETTINGS allow_experimental_lightweight_update = 1;

SELECT 'mut_patch_opt1', id, m['a'] FROM t_map_mut_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1, apply_patch_parts = 1;
SELECT 'mut_patch_opt0', id, m['a'] FROM t_map_mut_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1, apply_patch_parts = 1;
DROP TABLE t_map_mut_patch;

DROP TABLE IF EXISTS t_map_buckets_alter;
CREATE TABLE t_map_buckets_alter (id UInt64, m Map(Int64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_buckets_alter;
INSERT INTO t_map_buckets_alter VALUES (1, {2: 42});
ALTER TABLE t_map_buckets_alter MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT 'buckets_alter_opt1', m['02'], m['+2'], m['2'] FROM t_map_buckets_alter SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'buckets_alter_opt0', m['02'], m['+2'], m['2'] FROM t_map_buckets_alter SETTINGS optimize_functions_to_subcolumns = 0;

ALTER TABLE t_map_buckets_alter UPDATE m = map('2', toUInt64(99)) WHERE id = 1 SETTINGS mutations_sync = 0;
SELECT 'buckets_upd_opt1', m['02'], m['2'] FROM t_map_buckets_alter SETTINGS optimize_functions_to_subcolumns = 1, apply_mutations_on_fly = 1;
SELECT 'buckets_upd_opt0', m['02'], m['2'] FROM t_map_buckets_alter SETTINGS optimize_functions_to_subcolumns = 0, apply_mutations_on_fly = 1;
DROP TABLE t_map_buckets_alter;

SELECT '=== 5. Pending mutation reading key subcolumn as input (#138130) ===';

DROP TABLE IF EXISTS t_map_input_subcol_compact;
CREATE TABLE t_map_input_subcol_compact (id UInt64, m Map(String, UInt64), x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

SYSTEM STOP MERGES t_map_input_subcol_compact;
INSERT INTO t_map_input_subcol_compact VALUES (1, {'a': 42}, 0);
ALTER TABLE t_map_input_subcol_compact UPDATE x = m.key_a + 5 WHERE id = 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';

SELECT 'in_compact_opt0', x, m['a'] FROM t_map_input_subcol_compact SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0;
SELECT 'in_compact_opt1', x, m['a'] FROM t_map_input_subcol_compact SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;
SELECT 'in_compact_pw1', x FROM t_map_input_subcol_compact WHERE m['a'] = 42 SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
DROP TABLE t_map_input_subcol_compact;

DROP TABLE IF EXISTS t_map_input_subcol_wide;
CREATE TABLE t_map_input_subcol_wide (id UInt64, m Map(String, UInt64), x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_input_subcol_wide;
INSERT INTO t_map_input_subcol_wide VALUES (1, {'a': 42}, 0), (2, {'a': 10}, 0);
ALTER TABLE t_map_input_subcol_wide UPDATE x = m.key_a + 5 WHERE id = 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
ALTER TABLE t_map_input_subcol_wide DELETE WHERE m.key_a = 10 SETTINGS mutations_sync = 0;

SELECT 'in_wide_opt0', id, x, m['a'] FROM t_map_input_subcol_wide ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0;
SELECT 'in_wide_opt1', id, x, m['a'] FROM t_map_input_subcol_wide ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;

ALTER TABLE t_map_input_subcol_wide UPDATE m = map('a', toUInt64(99)) WHERE id = 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
SELECT 'in_wide_both_opt0', id, x, m['a'] FROM t_map_input_subcol_wide ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0;
SELECT 'in_wide_both_opt1', id, x, m['a'] FROM t_map_input_subcol_wide ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;
DROP TABLE t_map_input_subcol_wide;
