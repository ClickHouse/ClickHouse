SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 0;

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
SELECT '=== 10. Wrapped ColumnReplicated / ColumnConst Map key subcolumn extraction ===';

SELECT x, m.key_a, m.key_missing
FROM (SELECT materialize(map('a', toInt64(42), 'b', toInt64(7))) AS m, arrayJoin([1, 2, 3]) AS x)
ORDER BY x
SETTINGS enable_lazy_columns_replication = 1;

SELECT x, m.key_a, m.key_missing
FROM (SELECT map('a', toInt64(42)) AS m, arrayJoin([1, 2]) AS x)
ORDER BY x
SETTINGS enable_lazy_columns_replication = 1;

SELECT '=== 11. Map -> JSON ALTER MODIFY (Wide, Compact, Memory, LWU) and Nested -> JSON no LOGICAL_ERROR ===';

DROP TABLE IF EXISTS t_map_to_json_wide;
CREATE TABLE t_map_to_json_wide (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

SYSTEM STOP MERGES t_map_to_json_wide;
INSERT INTO t_map_to_json_wide VALUES (1, {'a': 10, 'key_a': 7}), (2, {'a': 20});
UPDATE t_map_to_json_wide SET m = map('a', 30, 'key_a', 99) WHERE id = 2;
ALTER TABLE t_map_to_json_wide MODIFY COLUMN m JSON SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.a FROM t_map_to_json_wide ORDER BY id;
DROP TABLE t_map_to_json_wide;

DROP TABLE IF EXISTS t_map_to_json_compact;
CREATE TABLE t_map_to_json_compact (id UInt64, m Map(String, Int32))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

SYSTEM STOP MERGES t_map_to_json_compact;
INSERT INTO t_map_to_json_compact VALUES (1, {'a': 10, 'key_a': 7}), (2, {'a': 20});
ALTER TABLE t_map_to_json_compact MODIFY COLUMN m JSON SETTINGS alter_sync = 0;

SELECT id, m.key_a, m.a FROM t_map_to_json_compact ORDER BY id;
DROP TABLE t_map_to_json_compact;

DROP TABLE IF EXISTS t_map_to_json_mem;
CREATE TABLE t_map_to_json_mem (id UInt64, m Map(String, Int32)) ENGINE = Memory;
INSERT INTO t_map_to_json_mem VALUES (1, {'a': 10, 'key_a': 7}), (2, {'a': 20});
ALTER TABLE t_map_to_json_mem MODIFY COLUMN m JSON;

SELECT id, m.key_a, m.a FROM t_map_to_json_mem ORDER BY id;
DROP TABLE t_map_to_json_mem;

DROP TABLE IF EXISTS t_nested_map_to_json;
CREATE TABLE t_nested_map_to_json (id UInt64, n Nested(m Map(String, Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_map_to_json;
INSERT INTO t_nested_map_to_json VALUES (1, [{'a': 10}, {}], ['bad1', 'bad2']);
ALTER TABLE t_nested_map_to_json MODIFY COLUMN `n.m` String SETTINGS alter_sync = 0;
ALTER TABLE t_nested_map_to_json MODIFY COLUMN `n.m` JSON(max_dynamic_types = 154, max_dynamic_paths = 1517) SETTINGS alter_sync = 0;
SELECT id, n.m.key_a, n.m.key_absent FROM t_nested_map_to_json ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1; -- { serverError TYPE_MISMATCH }
DROP TABLE t_nested_map_to_json;

DROP TABLE IF EXISTS t_nested_tuple_to_json;
CREATE TABLE t_nested_tuple_to_json (id UInt64, n Nested(m Tuple(a Int32), bad String))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nested_tuple_to_json;
INSERT INTO t_nested_tuple_to_json VALUES (1, [(10)], ['bad1']);
ALTER TABLE t_nested_tuple_to_json MODIFY COLUMN `n.m` String SETTINGS alter_sync = 0;
ALTER TABLE t_nested_tuple_to_json MODIFY COLUMN `n.m` JSON SETTINGS alter_sync = 0;
SELECT id, n.m.a FROM t_nested_tuple_to_json ORDER BY id;
DROP TABLE t_nested_tuple_to_json;
