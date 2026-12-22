SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 0;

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
