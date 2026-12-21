SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 0;

SELECT '=== 1. Wide with_buckets: value default & key type ALTER MODIFY COLUMN ===';

DROP TABLE IF EXISTS t_wide_val;
CREATE TABLE t_wide_val (id UInt64, m Map(String, Int32), t Tuple(x UInt64, m Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_wide_val;
INSERT INTO t_wide_val VALUES (1, {'a': 10, 'b': 20}, (1, {'a': 7})), (2, {'b': 30}, (2, {}));
ALTER TABLE t_wide_val
    MODIFY COLUMN m Map(String, String),
    MODIFY COLUMN t Tuple(x UInt64, m Map(String, String))
SETTINGS alter_sync = 0;

-- Absent keys must yield '' (String default), NOT '0' (cast of Int32 default).
SELECT id, m['a'], m['absent'], t.m.key_a, t.m.key_absent
FROM t_wide_val ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], t.m.key_a, t.m.key_absent
FROM t_wide_val ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
-- Co-read full Map + multiple key subcolumns + PREWHERE on altered key subcolumn.
SELECT id, m, m['a'], m['absent']
FROM t_wide_val PREWHERE m['absent'] = '' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m, m['a'], m['absent']
FROM t_wide_val PREWHERE m['absent'] = '' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Also verify Int32 -> Nullable(Int32): absent key must yield NULL, NOT 0.
DROP TABLE IF EXISTS t_wide_null;
CREATE TABLE t_wide_null (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_wide_null;
INSERT INTO t_wide_null VALUES (1, {'a': 10}), (2, {});
ALTER TABLE t_wide_null MODIFY COLUMN m Map(String, Nullable(Int32)) SETTINGS alter_sync = 0;
SELECT id, m['a'], m['absent'], isNull(m['absent'])
FROM t_wide_null ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], isNull(m['absent'])
FROM t_wide_null ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_wide_val;
DROP TABLE t_wide_null;

SELECT '=== 2. Wide with_buckets: key type ALTER MODIFY COLUMN (UInt32->String, String->Int64, Date->UInt16, String->Enum8) ===';

DROP TABLE IF EXISTS t_wide_keys;
CREATE TABLE t_wide_keys
(
    id UInt64,
    mu Map(UInt32, Int64),
    ms Map(String, Int64),
    md Map(Date, Int64),
    me Map(String, Int64),
    old_m Map(String, String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_wide_keys;
INSERT INTO t_wide_keys VALUES
    (1, {1: 100, 2: 200}, {'01': 111, '1': 222}, {'2020-01-01': 42}, {'a': 77}, {'k': '5'}),
    (2, {3: 300}, {'2': 333}, {'2020-01-02': 84}, {'b': 88}, {});

ALTER TABLE t_wide_keys
    MODIFY COLUMN mu Map(String, Int64),
    MODIFY COLUMN ms Map(Int64, Int64),
    MODIFY COLUMN md Map(UInt16, Int64),
    MODIFY COLUMN me Map(Enum8('a' = 1, 'b' = 2), Int64),
    RENAME COLUMN old_m TO new_m
SETTINGS alter_sync = 0;

-- toUInt16(toDate('2020-01-01')) = 18262
SELECT id, mu['1'], mu['01'], mu['abc'], ms[1], ms[2], md[18262], me['a'], me['b'], new_m['k'], new_m['absent']
FROM t_wide_keys ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, mu['1'], mu['01'], mu['abc'], ms[1], ms[2], md[18262], me['a'], me['b'], new_m['k'], new_m['absent']
FROM t_wide_keys ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id FROM t_wide_keys PREWHERE md[18262] = 42 AND new_m['absent'] = '' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM t_wide_keys PREWHERE md[18262] = 42 AND new_m['absent'] = '' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_wide_keys;

SELECT '=== 3. Compact parts (with and without substream marks) cross-type ALTER MODIFY COLUMN ===';

DROP TABLE IF EXISTS t_compact_sub;
CREATE TABLE t_compact_sub (id UInt64, m Map(String, Int32), md Map(Date, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000,
    write_marks_for_substreams_in_compact_parts = 1;

SYSTEM STOP MERGES t_compact_sub;
INSERT INTO t_compact_sub VALUES (1, {'a': 10}, {'2020-01-01': 42}), (2, {}, {});
ALTER TABLE t_compact_sub MODIFY COLUMN m Map(String, String), MODIFY COLUMN md Map(UInt16, Int64) SETTINGS alter_sync = 0;
SELECT id, m['a'], m['absent'], md[18262] FROM t_compact_sub ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], md[18262] FROM t_compact_sub ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_compact_sub;

DROP TABLE IF EXISTS t_compact_nosub;
CREATE TABLE t_compact_nosub (id UInt64, m Map(String, Int32), md Map(Date, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000,
    write_marks_for_substreams_in_compact_parts = 0;

SYSTEM STOP MERGES t_compact_nosub;
INSERT INTO t_compact_nosub VALUES (1, {'a': 10}, {'2020-01-01': 42}), (2, {}, {});
ALTER TABLE t_compact_nosub MODIFY COLUMN m Map(String, String), MODIFY COLUMN md Map(UInt16, Int64) SETTINGS alter_sync = 0;
SELECT id, m['a'], m['absent'], md[18262] FROM t_compact_nosub ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], md[18262] FROM t_compact_nosub ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_compact_nosub;

SELECT '=== 4. Lightweight UPDATE patch parts + cross-type ALTER MODIFY COLUMN ===';

DROP TABLE IF EXISTS t_patch_alter;
CREATE TABLE t_patch_alter (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_alter;
INSERT INTO t_patch_alter VALUES (1, {'a': 1}), (2, {'b': 2});
UPDATE t_patch_alter SET m = map('a', 99) WHERE id = 2 SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_patch_alter MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m['a'], m['absent'] FROM t_patch_alter ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_patch_alter ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_patch_alter;

DROP TABLE IF EXISTS t_patch_alter_key;
CREATE TABLE t_patch_alter_key (id UInt64, md Map(Date, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_alter_key;
INSERT INTO t_patch_alter_key VALUES (1, {'2020-01-01': 10}), (2, {});
UPDATE t_patch_alter_key SET md = map(toDate('2020-01-01'), 777) WHERE id = 2 SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_patch_alter_key MODIFY COLUMN md Map(UInt16, Int64) SETTINGS alter_sync = 0;

SELECT id, md[18262], md[1] FROM t_patch_alter_key ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, md[18262], md[1] FROM t_patch_alter_key ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_patch_alter_key;

SELECT '=== 5. Missing-column marker (all-empty Map) + StorageMemory ALTER MODIFY COLUMN ===';

DROP TABLE IF EXISTS t_empty_marker;
CREATE TABLE t_empty_marker (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_missing_columns',
    skip_empty_columns_on_insert = 1,
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_empty_marker;
INSERT INTO t_empty_marker VALUES (1, {}), (2, {});
ALTER TABLE t_empty_marker MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;
SELECT id, m['absent'], length(m['absent']) FROM t_empty_marker ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['absent'], length(m['absent']) FROM t_empty_marker ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_empty_marker;

DROP TABLE IF EXISTS t_mem_alter;
CREATE TABLE t_mem_alter (id UInt64, m Map(String, Int32), mu Map(UInt32, Int64)) ENGINE = Memory;
INSERT INTO t_mem_alter VALUES (1, {'a': 10}, {1: 100}), (2, {}, {2: 200});
ALTER TABLE t_mem_alter MODIFY COLUMN m Map(String, String), MODIFY COLUMN mu Map(String, Int64);
SELECT id, m.key_a, m.key_absent, mu.key_1, mu.key_01 FROM t_mem_alter ORDER BY id;
DROP TABLE t_mem_alter;

SELECT '=== 6. Pending DROP/RENAME shadowing physical column named m.key_x (Wide & Compact) ===';

-- 6a. Part has physical `m.key_x` AND `m` (both renamed/dropped in one ALTER, then `m` re-added):
--     In the old part, `m.key_x` is still physically stored (999) while new `m` is missing.
--     Reading `m['x']` / `m.key_x` must return default 0, NOT 999 from the old physical `m.key_x`.
DROP TABLE IF EXISTS t_shadow_drop_readd;
CREATE TABLE t_shadow_drop_readd (id UInt64, m Map(String, Int64), `m.key_x` Int64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_shadow_drop_readd;
INSERT INTO t_shadow_drop_readd VALUES (1, {'x': 10}, 999), (2, {'y': 20}, 888);
ALTER TABLE t_shadow_drop_readd DROP COLUMN `m.key_x`, DROP COLUMN m SETTINGS alter_sync = 0;
ALTER TABLE t_shadow_drop_readd ADD COLUMN m Map(String, Int64) SETTINGS alter_sync = 0;

SELECT id, m['x'], m.key_x FROM t_shadow_drop_readd ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['x'], m.key_x FROM t_shadow_drop_readd ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_shadow_drop_readd;

-- 6b. Part has physical `m.key_x` AND `m`; `ALTER` renames `m` -> `m_old`, drops `m.key_x`, and re-adds `m` via `m2` -> `m`:
--     Old part still stores physical `m.key_x` (999) alongside physical `m2` ({'x': 10}).
--     Reading `m['x']` / `m.key_x` must read from `m2` (10), NOT physical `m.key_x` (999).
DROP TABLE IF EXISTS t_shadow_rename_wide;
CREATE TABLE t_shadow_rename_wide (id UInt64, m2 Map(String, Int64), `m.key_x` Int64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_shadow_rename_wide;
INSERT INTO t_shadow_rename_wide VALUES (1, {'x': 10, 'y': 20}, 999), (2, {'y': 30}, 888);
ALTER TABLE t_shadow_rename_wide DROP COLUMN `m.key_x`, RENAME COLUMN m2 TO m SETTINGS alter_sync = 0;

SELECT id, m['x'], m.key_x FROM t_shadow_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['x'], m.key_x FROM t_shadow_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_shadow_rename_wide;

-- 6c. Same pending DROP + RENAME shadowing on a Compact part.
DROP TABLE IF EXISTS t_shadow_rename_compact;
CREATE TABLE t_shadow_rename_compact (id UInt64, m2 Map(String, Int64), `m.key_x` Int64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_shadow_rename_compact;
INSERT INTO t_shadow_rename_compact VALUES (1, {'x': 10}, 999), (2, {}, 888);
ALTER TABLE t_shadow_rename_compact DROP COLUMN `m.key_x`, RENAME COLUMN m2 TO m SETTINGS alter_sync = 0;

SELECT id, m['x'], m.key_x FROM t_shadow_rename_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['x'], m.key_x FROM t_shadow_rename_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_shadow_rename_compact;

-- 6d. Pending DROP + RENAME physical dotted column shadowing for a Tuple subcolumn with share_nested_offsets = 0.
DROP TABLE IF EXISTS t_shadow_tuple;
CREATE TABLE t_shadow_tuple (id UInt64, t2 Tuple(x Int64), `t.x` Int64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    share_nested_offsets = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_shadow_tuple;
INSERT INTO t_shadow_tuple VALUES (1, (10), 999), (2, (20), 888);
ALTER TABLE t_shadow_tuple DROP COLUMN `t.x`, RENAME COLUMN t2 TO t SETTINGS alter_sync = 0;

SELECT id, t.x FROM t_shadow_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.x FROM t_shadow_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_shadow_tuple;

SELECT '=== 7. Multi-granule sparse Tuple co-read + PREWHERE + columns cache across ALTER MODIFY ===';

DROP TABLE IF EXISTS t_sparse_tuple;
CREATE TABLE t_sparse_tuple (id UInt64, t Tuple(x Int64, m Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    index_granularity = 2,
    ratio_of_defaults_for_sparse_serialization = 0.0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_sparse_tuple;
INSERT INTO t_sparse_tuple VALUES
    (1, (0, {'a': 1})), (2, (10, {'a': 2})), (3, (30, {'a': 3})), (4, (0, {'a': 4})),
    (5, (0, {})), (6, (50, {'a': 6}));
ALTER TABLE t_sparse_tuple MODIFY COLUMN t Tuple(x Int64, m Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent, t.x
FROM t_sparse_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, use_columns_cache = 1;
SELECT id, t.m.key_a, t.m.key_absent, t.x
FROM t_sparse_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, use_columns_cache = 1;
SELECT id, t, t.m.key_a, t.m.key_absent
FROM t_sparse_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, use_columns_cache = 1;
SELECT id, t, t.m.key_a, t.m.key_absent
FROM t_sparse_tuple ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, use_columns_cache = 1;
DROP TABLE t_sparse_tuple;

SELECT '=== 8. Pre-ALTER MODIFY DELETE, on-fly UPDATE, LWU, multi-patch, ADD COLUMN + LWU, and PREWHERE projection ===';

DROP TABLE IF EXISTS t_lwu_fix;
CREATE TABLE t_lwu_fix (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_lwu_fix;
INSERT INTO t_lwu_fix VALUES (1, {'a': 'not_a_number'}), (2, {'a': '42'}), (3, {'a': '7'});
UPDATE t_lwu_fix SET m = map('a', '100') WHERE id = 1;
ALTER TABLE t_lwu_fix MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
UPDATE t_lwu_fix SET m = map('a', 300) WHERE id = 3;

SELECT id, m['a'], m['absent'] FROM t_lwu_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_lwu_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_lwu_fix;

DROP TABLE IF EXISTS t_del_fix;
CREATE TABLE t_del_fix (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_del_fix VALUES (1, {'a': 'not_a_number'}), (2, {'a': '42'});
DELETE FROM t_del_fix WHERE id = 1;
SYSTEM STOP MERGES t_del_fix;
ALTER TABLE t_del_fix MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m['a'], m['absent'] FROM t_del_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_del_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_del_fix;

DROP TABLE IF EXISTS t_prewhere_filter_fix;
CREATE TABLE t_prewhere_filter_fix (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_prewhere_filter_fix;
INSERT INTO t_prewhere_filter_fix VALUES (1, {'a': 'not_a_number'}), (2, {'a': '42'});
ALTER TABLE t_prewhere_filter_fix MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m['a'], m['absent'] FROM t_prewhere_filter_fix PREWHERE id = 2 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_prewhere_filter_fix PREWHERE id = 2 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_prewhere_filter_fix;

DROP TABLE IF EXISTS t_upd_mut_fix;
CREATE TABLE t_upd_mut_fix (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_upd_mut_fix;
INSERT INTO t_upd_mut_fix VALUES (1, {'a': 'not_a_number'}), (2, {'a': '42'});
ALTER TABLE t_upd_mut_fix UPDATE m = map('a', '77') WHERE 1 SETTINGS mutations_sync = 0;
ALTER TABLE t_upd_mut_fix MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m['a'], m['absent'] FROM t_upd_mut_fix ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_upd_mut_fix ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0;
DROP TABLE t_upd_mut_fix;

DROP TABLE IF EXISTS t_add_lwu_fix;
CREATE TABLE t_add_lwu_fix (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_add_lwu_fix;
INSERT INTO t_add_lwu_fix VALUES (1), (2);
ALTER TABLE t_add_lwu_fix ADD COLUMN m Map(String, Int32);
UPDATE t_add_lwu_fix SET m = map('a', 10) WHERE id = 1;
ALTER TABLE t_add_lwu_fix MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m['a'], m['absent'] FROM t_add_lwu_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_add_lwu_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_add_lwu_fix;

DROP TABLE IF EXISTS t_add_lwu_default_fix;
CREATE TABLE t_add_lwu_default_fix (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_add_lwu_default_fix;
INSERT INTO t_add_lwu_default_fix VALUES (1), (2);
ALTER TABLE t_add_lwu_default_fix ADD COLUMN md Map(String, Int32) DEFAULT map('a', 1, 'b', 2);
UPDATE t_add_lwu_default_fix SET md = map('a', 1, 'b', 20) WHERE id = 1;
ALTER TABLE t_add_lwu_default_fix MODIFY COLUMN md Map(String, String) SETTINGS alter_sync = 0;

SELECT id, md['a'], md['b'], md['absent'] FROM t_add_lwu_default_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, md['a'], md['b'], md['absent'] FROM t_add_lwu_default_fix ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, md['b'], md['absent'] FROM t_add_lwu_default_fix PREWHERE md['a'] = '1' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, md['b'], md['absent'] FROM t_add_lwu_default_fix PREWHERE md['a'] = '1' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_add_lwu_default_fix;

DROP TABLE IF EXISTS t_prewhere_proj;
CREATE TABLE t_prewhere_proj (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_prewhere_proj;
INSERT INTO t_prewhere_proj VALUES (1, {'a': 1, 'b': 10}), (2, {'a': 2, 'b': 20}), (3, {'a': 1, 'b': 30});
ALTER TABLE t_prewhere_proj MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m['b'], m['absent'] FROM t_prewhere_proj PREWHERE m['a'] = '1' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['b'], m['absent'] FROM t_prewhere_proj PREWHERE m['a'] = '1' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_prewhere_proj;

SELECT '=== 9. Newly added Map inside Tuple + Array(Map) + trailing garbage key rejection ===';

DROP TABLE IF EXISTS t_tuple_add_map;
CREATE TABLE t_tuple_add_map (id UInt64, t Tuple(x Int64), am Array(Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_add_map;
INSERT INTO t_tuple_add_map VALUES (1, (10), [{'a': 1}, {'b': 2}]), (2, (20), [{}]);
ALTER TABLE t_tuple_add_map
    MODIFY COLUMN t Tuple(x Int64, m Map(String, String)),
    MODIFY COLUMN am Array(Map(String, String))
SETTINGS alter_sync = 0;

SELECT id, t.x, t.m.key_a, am.key_a, am.key_absent
FROM t_tuple_add_map ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.x, t.m.key_a, am.key_a, am.key_absent
FROM t_tuple_add_map ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_tuple_add_map;

DROP TABLE IF EXISTS t_bad_key_suffix;
CREATE TABLE t_bad_key_suffix (id UInt64, mi Map(Int64, Int64)) ENGINE = Memory;
INSERT INTO t_bad_key_suffix VALUES (1, {123: 7});
SELECT mi.key_123abc FROM t_bad_key_suffix; -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_bad_key_suffix;

SELECT '=== 10. Wrapped ColumnReplicated / ColumnConst Map key subcolumn extraction ===';

SELECT x, m.key_a, m.key_missing
FROM (SELECT materialize(map('a', toInt64(42), 'b', toInt64(7))) AS m, arrayJoin([1, 2, 3]) AS x)
ORDER BY x
SETTINGS enable_lazy_columns_replication = 1;

SELECT x, m.key_a, m.key_missing
FROM (SELECT map('a', toInt64(42)) AS m, arrayJoin([1, 2]) AS x)
ORDER BY x
SETTINGS enable_lazy_columns_replication = 1;

SELECT '=== 11. Flattened Nested Map ALTER MODIFY (Wide & Compact, plus renamed leaf) ===';

DROP TABLE IF EXISTS t_nested_wide;
CREATE TABLE t_nested_wide (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_wide;
INSERT INTO t_nested_wide VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_wide MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m`), arrayMap(x -> x['absent'], `n.m`) FROM t_nested_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_wide;

DROP TABLE IF EXISTS t_nested_compact;
CREATE TABLE t_nested_compact (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_nested_compact;
INSERT INTO t_nested_compact VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_compact MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m`), arrayMap(x -> x['absent'], `n.m`) FROM t_nested_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_compact;

DROP TABLE IF EXISTS t_nested_rename_wide;
CREATE TABLE t_nested_rename_wide (id UInt64, n Nested(m Map(String, Int32)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_rename_wide;
INSERT INTO t_nested_rename_wide VALUES (1, [{'a': 10}, {}]);
ALTER TABLE t_nested_rename_wide RENAME COLUMN `n.m` TO `n.m2` SETTINGS alter_sync = 0;

SELECT id, n.m2.key_a, n.m2.key_absent FROM t_nested_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m2`), arrayMap(x -> x['absent'], `n.m2`) FROM t_nested_rename_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_rename_wide;

SELECT '=== 12. Unchanged Map inside Tuple/Nested with unconvertible altered sibling ===';

DROP TABLE IF EXISTS t_tuple_sibling_mem;
CREATE TABLE t_tuple_sibling_mem (t Tuple(m Map(String, Int32), bad String)) ENGINE = Memory;
INSERT INTO t_tuple_sibling_mem VALUES (({'a': 10}, 'bad'));
ALTER TABLE t_tuple_sibling_mem MODIFY COLUMN t Tuple(m Map(String, Int32), bad UInt64);
SELECT t.m.key_a, t.m.key_absent FROM t_tuple_sibling_mem;
DROP TABLE t_tuple_sibling_mem;

DROP TABLE IF EXISTS t_tuple_sibling_mt;
CREATE TABLE t_tuple_sibling_mt (id UInt64, t Tuple(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_sibling_mt;
INSERT INTO t_tuple_sibling_mt VALUES (1, ({'a': 10}, 'bad'));
ALTER TABLE t_tuple_sibling_mt MODIFY COLUMN t Tuple(m Map(String, Int32), bad UInt64) SETTINGS alter_sync = 0;
SELECT id, t.m.key_a, t.m.key_absent FROM t_tuple_sibling_mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_sibling_mt;

DROP TABLE IF EXISTS t_nested_sibling_mt;
CREATE TABLE t_nested_sibling_mt (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_sibling_mt;
INSERT INTO t_nested_sibling_mt VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_sibling_mt MODIFY COLUMN `n.bad` Array(UInt64) SETTINGS alter_sync = 0;
SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_sibling_mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_nested_sibling_mt;

SELECT '=== 13. On-fly ALTER UPDATE -> lightweight UPDATE -> ALTER MODIFY COLUMN ===';

DROP TABLE IF EXISTS t_interleaved_mut_lwu;
CREATE TABLE t_interleaved_mut_lwu (id UInt64, m Map(String, Int32), x UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_interleaved_mut_lwu;
INSERT INTO t_interleaved_mut_lwu VALUES (1, {'a': 10}, 0), (2, {'a': 20}, 0);
ALTER TABLE t_interleaved_mut_lwu UPDATE x = m['a'] WHERE 1 SETTINGS mutations_sync = 0;
UPDATE t_interleaved_mut_lwu SET m = map('a', 99) WHERE id = 1;
ALTER TABLE t_interleaved_mut_lwu MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent, x FROM t_interleaved_mut_lwu ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], x FROM t_interleaved_mut_lwu ORDER BY id SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 0;
DROP TABLE t_interleaved_mut_lwu;

SELECT '=== 14. Mixed pre/post-ALTER patches on added Map, added Nested Map patch, and LowCardinality prefix ===';

DROP TABLE IF EXISTS t_mixed_added_patches;
CREATE TABLE t_mixed_added_patches (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_mixed_added_patches;
INSERT INTO t_mixed_added_patches VALUES (1), (2), (3);
ALTER TABLE t_mixed_added_patches ADD COLUMN m Map(String, Int32) DEFAULT map('a', 1);
UPDATE t_mixed_added_patches SET m = map('a', 10) WHERE id = 1;
ALTER TABLE t_mixed_added_patches MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;
UPDATE t_mixed_added_patches SET m = map('a', '20') WHERE id = 2;

SELECT id, m.key_a, m.key_absent FROM t_mixed_added_patches ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_mixed_added_patches ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_mixed_added_patches;

DROP TABLE IF EXISTS t_nested_added_patch;
CREATE TABLE t_nested_added_patch (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_nested_added_patch;
INSERT INTO t_nested_added_patch VALUES (1), (2), (3);
ALTER TABLE t_nested_added_patch ADD COLUMN `n.m` Array(Map(String, Int32)) DEFAULT [map('a', 1)];
UPDATE t_nested_added_patch SET `n.m` = [map('a', 10)] WHERE id = 1;
ALTER TABLE t_nested_added_patch MODIFY COLUMN `n.m` Array(Map(String, String)) SETTINGS alter_sync = 0;
UPDATE t_nested_added_patch SET `n.m` = [map('a', '20')] WHERE id = 2;

SELECT id, n.m.key_a, n.m.key_absent, `n.m` FROM t_nested_added_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, arrayMap(x -> x['a'], `n.m`), arrayMap(x -> x['absent'], `n.m`), `n.m` FROM t_nested_added_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_added_patch;

DROP TABLE IF EXISTS t_lc_prefix_wide;
CREATE TABLE t_lc_prefix_wide (id UInt64, m Map(String, String), m_rev Map(String, LowCardinality(String)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

SYSTEM STOP MERGES t_lc_prefix_wide;
INSERT INTO t_lc_prefix_wide VALUES (1, {'a': 'x'}, {'a': 'y'}), (2, {}, {});
ALTER TABLE t_lc_prefix_wide
    MODIFY COLUMN m Map(String, LowCardinality(String)),
    MODIFY COLUMN m_rev Map(String, String)
SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent, m_rev.key_a, m_rev.key_absent FROM t_lc_prefix_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], m_rev['a'], m_rev['absent'] FROM t_lc_prefix_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_lc_prefix_wide;

DROP TABLE IF EXISTS t_lc_prefix_compact;
CREATE TABLE t_lc_prefix_compact (id UInt64, m Map(String, String), m_rev Map(String, LowCardinality(String)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

SYSTEM STOP MERGES t_lc_prefix_compact;
INSERT INTO t_lc_prefix_compact VALUES (1, {'a': 'x'}, {'a': 'y'}), (2, {}, {});
ALTER TABLE t_lc_prefix_compact
    MODIFY COLUMN m Map(String, LowCardinality(String)),
    MODIFY COLUMN m_rev Map(String, String)
SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent, m_rev.key_a, m_rev.key_absent FROM t_lc_prefix_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'], m_rev['a'], m_rev['absent'] FROM t_lc_prefix_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_lc_prefix_compact;

SELECT '=== 15. Simultaneous Map + unconvertible Tuple sibling change and Wide/Compact basic unparseable old key ===';

DROP TABLE IF EXISTS t_tuple_both_mem;
CREATE TABLE t_tuple_both_mem (t Tuple(m Map(String, Int32), bad String)) ENGINE = Memory;
INSERT INTO t_tuple_both_mem VALUES (({'a': 10}, 'bad'));
ALTER TABLE t_tuple_both_mem MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64);
SELECT t.m.key_a, t.m.key_absent FROM t_tuple_both_mem;
DROP TABLE t_tuple_both_mem;

DROP TABLE IF EXISTS t_tuple_both_wide;
CREATE TABLE t_tuple_both_wide (id UInt64, t Tuple(m Map(String, Int32), bad String), tn Tuple(a Tuple(m Map(String, Int32), bad1 String), bad2 String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_tuple_both_wide;
INSERT INTO t_tuple_both_wide VALUES (1, ({'a': 10, 'b': 20}, 'bad'), (({'a': 7}, 'bad1'), 'bad2')), (2, ({}, 'bad'), (({}, 'bad1'), 'bad2'));
ALTER TABLE t_tuple_both_wide
    MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64),
    MODIFY COLUMN tn Tuple(a Tuple(m Map(String, String), bad1 UInt64), bad2 UInt64)
SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent, tn.a.m.key_a, tn.a.m.key_absent FROM t_tuple_both_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.m.key_b, t.m.key_absent FROM t_tuple_both_wide PREWHERE t.m.key_a = '10' ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_both_wide;

DROP TABLE IF EXISTS t_tuple_both_compact;
CREATE TABLE t_tuple_both_compact (id UInt64, t Tuple(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_tuple_both_compact;
INSERT INTO t_tuple_both_compact VALUES (1, ({'a': 10}, 'bad')), (2, ({}, 'bad'));
ALTER TABLE t_tuple_both_compact MODIFY COLUMN t Tuple(m Map(String, String), bad UInt64) SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent FROM t_tuple_both_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_tuple_both_compact;

DROP TABLE IF EXISTS t_basic_unparseable_wide;
CREATE TABLE t_basic_unparseable_wide (id UInt64, m Map(UInt32, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic';

SYSTEM STOP MERGES t_basic_unparseable_wide;
INSERT INTO t_basic_unparseable_wide VALUES (1, {1: 8}), (2, {});
ALTER TABLE t_basic_unparseable_wide MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m.key_abc, m.key_1, m.key_01 FROM t_basic_unparseable_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['abc'], m['1'], m['01'] FROM t_basic_unparseable_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_basic_unparseable_wide;

DROP TABLE IF EXISTS t_basic_unparseable_compact;
CREATE TABLE t_basic_unparseable_compact (id UInt64, m Map(UInt32, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic';

SYSTEM STOP MERGES t_basic_unparseable_compact;
INSERT INTO t_basic_unparseable_compact VALUES (1, {1: 8}), (2, {});
ALTER TABLE t_basic_unparseable_compact MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, m.key_abc, m.key_1, m.key_01 FROM t_basic_unparseable_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['abc'], m['1'], m['01'] FROM t_basic_unparseable_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_basic_unparseable_compact;

SELECT '=== 16. Convertible Map entry alongside unconvertible unrequested entry (Memory, Wide/Compact, PREWHERE, Tuple, Nested, LWU) ===';

DROP TABLE IF EXISTS t_unconv_mem;
CREATE TABLE t_unconv_mem (id UInt64, m Map(String, String), t Tuple(m Map(String, String), bad String), am Array(Map(String, String))) ENGINE = Memory;
INSERT INTO t_unconv_mem VALUES (1, {'a': '10', 'b': 'bad'}, ({'a': '11', 'b': 'bad'}, 'bad2'), [{'a': '12', 'b': 'bad'}, {}]), (2, {'b': 'bad'}, ({'b': 'bad'}, 'bad2'), [{}]);
ALTER TABLE t_unconv_mem
    MODIFY COLUMN m Map(String, UInt64),
    MODIFY COLUMN t Tuple(m Map(String, UInt64), bad UInt64),
    MODIFY COLUMN am Array(Map(String, UInt64));

SELECT id, m.key_a, m.key_absent, t.m.key_a, t.m.key_absent, am.key_a, am.key_absent FROM t_unconv_mem ORDER BY id;
SELECT m FROM t_unconv_mem; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_unconv_mem;

DROP TABLE IF EXISTS t_unconv_wide_lwu;
CREATE TABLE t_unconv_wide_lwu (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_unconv_wide_lwu;
INSERT INTO t_unconv_wide_lwu VALUES
    (1, {'a': 'bad', 'b': 'bad', 'c': '20'}),
    (2, {'a': '20', 'b': 'bad', 'c': 'bad'}),
    (3, {'a': '30', 'b': 'bad', 'c': '30'});
-- Pre-ALTER LWU fixes row 1's 'a' while keeping 'b' unconvertible:
UPDATE t_unconv_wide_lwu SET m = map('a', '10', 'b', 'still_bad', 'c', '20') WHERE id = 1;
ALTER TABLE t_unconv_wide_lwu MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
-- Post-ALTER LWU updates row 3:
UPDATE t_unconv_wide_lwu SET m = map('a', 300, 'c', 300) WHERE id = 3;

SELECT id, m.key_a, m.key_absent FROM t_unconv_wide_lwu ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
-- Multi-step PREWHERE: row 2 has unconvertible 'c': 'bad' and is filtered out by PREWHERE m.key_a != 20.
SELECT id, m.key_c, m.key_absent FROM t_unconv_wide_lwu PREWHERE m.key_a != 20 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
-- Explicitly selecting `m` still casts all entries and throws on `'b': 'bad'`.
SELECT id, m, m.key_a FROM t_unconv_wide_lwu ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_unconv_wide_lwu;

DROP TABLE IF EXISTS t_unconv_wide_containers;
CREATE TABLE t_unconv_wide_containers (
    id UInt64,
    t Tuple(m Map(String, String), bad String),
    n Nested(m Map(String, String))
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_unconv_wide_containers;
INSERT INTO t_unconv_wide_containers VALUES
    (1, ({'a': '11', 'b': 'bad'}, 'bad2'), [{'a': '12', 'b': 'bad'}, {}]),
    (2, ({'b': 'bad'}, 'bad2'), [{}]);
ALTER TABLE t_unconv_wide_containers
    MODIFY COLUMN t Tuple(m Map(String, UInt64), bad UInt64),
    MODIFY COLUMN `n.m` Array(Map(String, UInt64))
SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent, n.m.key_a, n.m.key_absent
FROM t_unconv_wide_containers ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_wide_containers;

DROP TABLE IF EXISTS t_unconv_compact;
CREATE TABLE t_unconv_compact (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_unconv_compact;
INSERT INTO t_unconv_compact VALUES (1, {'a': '10', 'b': 'bad', 'c': '20'}), (2, {'a': '20', 'b': 'bad', 'c': 'bad'});
ALTER TABLE t_unconv_compact MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent FROM t_unconv_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m.key_c FROM t_unconv_compact PREWHERE m.key_a = 10 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_compact;

DROP TABLE IF EXISTS t_unconv_basic_wide;
CREATE TABLE t_unconv_basic_wide (id UInt64, m Map(UInt32, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_unconv_basic_wide;
INSERT INTO t_unconv_basic_wide VALUES (1, {1: '10', 2: 'bad'}), (2, {2: 'bad'});
ALTER TABLE t_unconv_basic_wide MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_1, m.key_01, m.key_abc FROM t_unconv_basic_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_unconv_basic_wide;

SELECT '=== 17. Added Map/Tuple supplied by pre-ALTER lightweight UPDATE patch with unconvertible unread entries ===';

DROP TABLE IF EXISTS t_added_unconv_patch;
CREATE TABLE t_added_unconv_patch (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_added_unconv_patch;
INSERT INTO t_added_unconv_patch VALUES (1), (2), (3);
ALTER TABLE t_added_unconv_patch ADD COLUMN m Map(String, String) DEFAULT map('a', '1');
UPDATE t_added_unconv_patch SET m = map('a', '10', 'b', 'bad') WHERE id = 1;
ALTER TABLE t_added_unconv_patch MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
UPDATE t_added_unconv_patch SET m = map('a', 300) WHERE id = 3;

SELECT id, m.key_a, m.key_absent FROM t_added_unconv_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m FROM t_added_unconv_patch ORDER BY id; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_added_unconv_patch;

DROP TABLE IF EXISTS t_added_tuple_unconv_patch;
CREATE TABLE t_added_tuple_unconv_patch (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_added_tuple_unconv_patch;
INSERT INTO t_added_tuple_unconv_patch VALUES (1), (2);
ALTER TABLE t_added_tuple_unconv_patch ADD COLUMN t Tuple(m Map(String, String), bad String) DEFAULT (map('a', '1'), '0');
UPDATE t_added_tuple_unconv_patch SET t = (map('a', '10', 'b', 'bad'), 'bad2') WHERE id = 1;
ALTER TABLE t_added_tuple_unconv_patch MODIFY COLUMN t Tuple(m Map(String, UInt64), bad UInt64) SETTINGS alter_sync = 0;

SELECT id, t.m.key_a, t.m.key_absent FROM t_added_tuple_unconv_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_added_tuple_unconv_patch;

DROP TABLE IF EXISTS t_added_nullable_patch;
CREATE TABLE t_added_nullable_patch (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_added_nullable_patch;
INSERT INTO t_added_nullable_patch VALUES (1), (2);
ALTER TABLE t_added_nullable_patch ADD COLUMN m Map(String, Int32) DEFAULT map('a', 1);
UPDATE t_added_nullable_patch SET m = map('a', 10) WHERE id = 1;
ALTER TABLE t_added_nullable_patch MODIFY COLUMN m Map(String, Nullable(Int32)) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent FROM t_added_nullable_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_added_nullable_patch ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_added_nullable_patch;

SELECT '=== 18. Default-expression dependencies referencing altered Map key subcolumns ===';

DROP TABLE IF EXISTS t_map_default_dep;
CREATE TABLE t_map_default_dep (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_default_dep;
INSERT INTO t_map_default_dep VALUES (1, {'a': 10}), (2, {});
ALTER TABLE t_map_default_dep MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;
ALTER TABLE t_map_default_dep ADD COLUMN x String DEFAULT m.key_a, ADD COLUMN y String DEFAULT concat('v:', x);

SELECT id, x, y FROM t_map_default_dep ORDER BY id;
SELECT id, m, x, y FROM t_map_default_dep ORDER BY id;
DROP TABLE t_map_default_dep;

DROP TABLE IF EXISTS t_map_default_unconv;
CREATE TABLE t_map_default_unconv (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_default_unconv;
INSERT INTO t_map_default_unconv VALUES (1, {'a': '10', 'b': 'bad'}), (2, {'b': 'bad'});
ALTER TABLE t_map_default_unconv MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
ALTER TABLE t_map_default_unconv ADD COLUMN x UInt64 DEFAULT m.key_a;

SELECT id, x FROM t_map_default_unconv ORDER BY id;
DROP TABLE t_map_default_unconv;

DROP TABLE IF EXISTS t_map_default_marker;
CREATE TABLE t_map_default_marker (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    skip_empty_columns_on_insert = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_map_default_marker;
INSERT INTO t_map_default_marker VALUES (1, {});
ALTER TABLE t_map_default_marker MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;
ALTER TABLE t_map_default_marker ADD COLUMN x String DEFAULT m.key_a;

SELECT id, x, length(x) FROM t_map_default_marker ORDER BY id;
DROP TABLE t_map_default_marker;

SELECT '=== 19. Obsolete / PREWHERE-filtered pre-ALTER patches, metadata-only ALTER + LWU, and 3-schema chain ===';

DROP TABLE IF EXISTS t_patch_order_base;
CREATE TABLE t_patch_order_base (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_order_base;
INSERT INTO t_patch_order_base VALUES (1, {'a': '1'}), (2, {'a': '2'});
UPDATE t_patch_order_base SET m = map('a', 'bad', 'b', 'bad2') WHERE id = 1;
UPDATE t_patch_order_base SET m = map('a', '10', 'b', 'bad3') WHERE id = 1;
ALTER TABLE t_patch_order_base MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent FROM t_patch_order_base ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_order_base;

DROP TABLE IF EXISTS t_patch_prewhere_base;
CREATE TABLE t_patch_prewhere_base (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_prewhere_base;
INSERT INTO t_patch_prewhere_base VALUES (1, {'a': '1'}), (2, {'a': '2'});
UPDATE t_patch_prewhere_base SET m = map('a', 'bad') WHERE id = 1;
ALTER TABLE t_patch_prewhere_base MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;

SELECT id, m.key_a FROM t_patch_prewhere_base PREWHERE id = 2 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_prewhere_base;

DROP TABLE IF EXISTS t_patch_order_added;
CREATE TABLE t_patch_order_added (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_order_added;
INSERT INTO t_patch_order_added VALUES (1), (2), (3);
ALTER TABLE t_patch_order_added ADD COLUMN m Map(String, String) DEFAULT map('a', '1');
UPDATE t_patch_order_added SET m = map('a', 'bad', 'b', 'bad2') WHERE id = 1;
UPDATE t_patch_order_added SET m = map('a', '10', 'b', 'bad3') WHERE id = 1;
UPDATE t_patch_order_added SET m = map('a', 'bad') WHERE id = 3;
ALTER TABLE t_patch_order_added MODIFY COLUMN m Map(String, UInt64) SETTINGS alter_sync = 0;
UPDATE t_patch_order_added SET m = map('a', 300) WHERE id = 3;

SELECT id, m.key_a, m.key_absent FROM t_patch_order_added ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m.key_a FROM t_patch_order_added PREWHERE id = 2 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_order_added;

DROP TABLE IF EXISTS t_patch_meta_nullable;
CREATE TABLE t_patch_meta_nullable (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_meta_nullable;
INSERT INTO t_patch_meta_nullable VALUES (1, {'a': 1}), (2, {'a': 2});
UPDATE t_patch_meta_nullable SET m = map('a', 10) WHERE id = 1;
ALTER TABLE t_patch_meta_nullable MODIFY COLUMN m Map(String, Nullable(Int32)) SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.key_absent FROM t_patch_meta_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['a'], m['absent'] FROM t_patch_meta_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_patch_meta_nullable;

DROP TABLE IF EXISTS t_patch_obsolete_key_type;
CREATE TABLE t_patch_obsolete_key_type (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_obsolete_key_type;
INSERT INTO t_patch_obsolete_key_type VALUES (1, {'1': 1}), (2, {'1': 2});
UPDATE t_patch_obsolete_key_type SET m = map('not_a_number', 99) WHERE id = 1;
UPDATE t_patch_obsolete_key_type SET m = map('1', 10) WHERE id = 1;
ALTER TABLE t_patch_obsolete_key_type MODIFY COLUMN m Map(UInt64, Int32) SETTINGS alter_sync = 0;

SELECT id, m.key_1, m.key_99 FROM t_patch_obsolete_key_type ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_obsolete_key_type;

SELECT '=== 20. Text-index fallback reader over altered Map key subcolumns ===';

DROP TABLE IF EXISTS t_map_text_fallback;
CREATE TABLE t_map_text_fallback (
    id UInt64,
    m Map(String, String),
    INDEX idx m.key_a TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    allow_experimental_text_index_phrase_search = 1,
    text_index_posting_list_codec = 'none';

SYSTEM STOP MERGES t_map_text_fallback;
INSERT INTO t_map_text_fallback VALUES (1, {'a': 'hello world'}), (2, {'a': 'goodbye world'}), (3, {});
ALTER TABLE t_map_text_fallback MODIFY COLUMN m Map(LowCardinality(String), String) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_map_text_fallback' SYNC FORMAT Null;

SELECT count() FROM t_map_text_fallback
WHERE hasPhrase(m.key_a, 'hello world')
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0;

SELECT count() FROM t_map_text_fallback
WHERE m.key_a LIKE '%hello%'
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0,
    text_index_like_min_pattern_length = 1;

DROP TABLE t_map_text_fallback;

DROP TABLE IF EXISTS t_tuple_text_fallback;
CREATE TABLE t_tuple_text_fallback (
    id UInt64,
    t Tuple(m Map(String, String), bad String),
    INDEX idx t.m.key_a TYPE text(tokenizer = splitByNonAlpha, support_phrase_search = 1)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    allow_experimental_text_index_phrase_search = 1,
    text_index_posting_list_codec = 'none';

SYSTEM STOP MERGES t_tuple_text_fallback;
INSERT INTO t_tuple_text_fallback VALUES (1, ({'a': 'hello world'}, 'bad'));
ALTER TABLE t_tuple_text_fallback MODIFY COLUMN t Tuple(m Map(LowCardinality(String), String), bad UInt64) SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_tuple_text_fallback' SYNC FORMAT Null;

SELECT count() FROM t_tuple_text_fallback
WHERE hasPhrase(t.m.key_a, 'hello world')
SETTINGS use_skip_indexes_on_data_read = 1,
    query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0;

DROP TABLE t_tuple_text_fallback;
