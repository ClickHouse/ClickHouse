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
