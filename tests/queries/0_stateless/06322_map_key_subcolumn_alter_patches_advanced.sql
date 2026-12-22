SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 0;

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

SELECT '=== 22. Multi-step PREWHERE parent patch version propagation, whole-parent Tuple patch, and mutation + pre-ALTER patch ===';

DROP TABLE IF EXISTS t_patch_prewhere_parent;
CREATE TABLE t_patch_prewhere_parent (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_prewhere_parent;
INSERT INTO t_patch_prewhere_parent VALUES (1, {'a': 1}), (2, {'a': 2});
UPDATE t_patch_prewhere_parent SET m = map('a', 10) WHERE id = 1;
ALTER TABLE t_patch_prewhere_parent MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;
UPDATE t_patch_prewhere_parent SET m = map('a', '200') WHERE id = 1;

SELECT id, m, m.key_a, m.key_absent
FROM t_patch_prewhere_parent
PREWHERE length(m) > 0
ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_prewhere_parent;

DROP TABLE IF EXISTS t_patch_whole_tuple_parent;
CREATE TABLE t_patch_whole_tuple_parent (id UInt64, t Tuple(a Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_whole_tuple_parent;
INSERT INTO t_patch_whole_tuple_parent VALUES (1, tuple(1)), (2, tuple(2));
UPDATE t_patch_whole_tuple_parent SET t = tuple(10) WHERE id = 1;
ALTER TABLE t_patch_whole_tuple_parent MODIFY COLUMN t Tuple(a Int32, m Map(String, String)) SETTINGS alter_sync = 0;

SELECT id, t.a, t.m.key_a FROM t_patch_whole_tuple_parent ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_whole_tuple_parent;

DROP TABLE IF EXISTS t_patch_mut_meta_helper;
CREATE TABLE t_patch_mut_meta_helper (id UInt64, flag UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_patch_mut_meta_helper;
INSERT INTO t_patch_mut_meta_helper VALUES (1, 0, {'a': 1, 'c': 10}), (2, 0, {'a': 2, 'c': 20});
ALTER TABLE t_patch_mut_meta_helper UPDATE flag = 1 WHERE id = 1 SETTINGS mutations_sync = 0;
UPDATE t_patch_mut_meta_helper SET m = map('a', 20, 'c', 200) WHERE id = 1;
ALTER TABLE t_patch_mut_meta_helper MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

SELECT id, flag, m.key_a, m.key_c, m.key_absent
FROM t_patch_mut_meta_helper
PREWHERE m.key_a = '20'
ORDER BY id
SETTINGS apply_mutations_on_fly = 1, optimize_functions_to_subcolumns = 1;
DROP TABLE t_patch_mut_meta_helper;
