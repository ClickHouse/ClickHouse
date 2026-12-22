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
