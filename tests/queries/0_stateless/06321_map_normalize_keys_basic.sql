-- Tags: no-random-merge-tree-settings

DROP TABLE IF EXISTS t_gate;
DROP TABLE IF EXISTS t_wide;
DROP TABLE IF EXISTS t_compact;

-- 1. Unhashable long stream names are allowed without `replace_long_file_name_to_hash = 1`.
CREATE TABLE t_gate (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, replace_long_file_name_to_hash = 0;
DROP TABLE t_gate;

-- 2. Wide parts with all UBA value types, multiple granules & multiple row groups
CREATE TABLE t_wide
(
    id UInt64,
    ms Map(String, LowCardinality(Nullable(String))),
    mi Map(String, Int64),
    mf Map(String, Float64),
    ma Map(String, Array(String))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    index_granularity = 4,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_wide VALUES
    (0, {}, {}, {}, {}),
    (1, {'a': 'x', 'b': NULL, '': 'empty_key'}, {'a': 10, 'b': 20}, {'f': 1.5}, {'arr': ['p', 'q']}),
    (2, {'a': 'y', 'c': 'z'}, {'a': 30, 'a': 31}, {'f': 2.5}, {'arr': []}),
    (3, {'b': 'not_null'}, {'c': 99}, {}, {}),
    (4, {}, {}, {}, {}),
    (5, {}, {}, {}, {}),
    (6, {}, {}, {}, {}),
    (7, {}, {}, {}, {}),
    (8, {'a': 'x', 'd': 'delta'}, {'a': 100, 'd': -5}, {'g': 3.25}, {'arr': ['r'], 'arr2': ['s', 't']}),
    (9, {'a': NULL, 'd': 'delta2'}, {'d': -6}, {'g': 4.75}, {'arr2': ['u']}),
    (10, {'e': 'eps'}, {'e': 42}, {}, {'arr': ['v', 'w']}),
    (11, {'a': 'z', 'e': 'eps2'}, {'a': 200}, {'f': 9.5}, {});

SELECT '--- wide full ---';
SELECT id, ms, mi, mf, ma FROM t_wide ORDER BY id;

SELECT '--- wide single keys (NULL vs absent, empty key, duplicate first-occurrence) ---';
SELECT
    id,
    ms['a'],
    ms['b'],
    ms[''],
    ms['nonexistent'],
    mi['a'],
    mi['nonexistent'],
    mf['f'],
    ma['arr'],
    ma['arr2']
FROM t_wide
ORDER BY id;

SELECT '--- wide mapContains (presence-only subcolumn) ---';
SELECT
    id,
    mapContains(ms, 'a'),
    mapContains(ms, 'b'),
    mapContains(ms, ''),
    mapContains(ms, 'nonexistent'),
    mapContains(mi, 'a'),
    mapContains(ma, 'arr2')
FROM t_wide
ORDER BY id;

SELECT '--- wide mapKeys / mapValues ---';
SELECT id, mapKeys(ms), mapKeys(mi), mapValues(mi) FROM t_wide ORDER BY id;

SELECT '--- wide PREWHERE + partial granule LIMIT ---';
SELECT id, ms['a'], mi['a'] FROM t_wide PREWHERE mapContains(ms, 'a') ORDER BY id LIMIT 3;
SELECT id, ms['a'], mi['d'] FROM t_wide WHERE id >= 2 AND id <= 9 ORDER BY id;

-- 3. Compact parts with identical data
CREATE TABLE t_compact AS t_wide
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    index_granularity = 4,
    map_normalize_keys = 1;

INSERT INTO t_compact SELECT * FROM t_wide;

SELECT '--- compact matches wide ---';
SELECT count() FROM
(
    SELECT id, ms, mi, mf, ma FROM t_wide
    EXCEPT
    SELECT id, ms, mi, mf, ma FROM t_compact
);

SELECT '--- compact single keys & presence & keys/values ---';
SELECT
    id,
    ms['a'],
    ms['b'],
    ms[''],
    ms['nonexistent'],
    mapContains(ms, 'b'),
    mapContains(ms, 'nonexistent'),
    mi['a'],
    ma['arr2'],
    arraySort(mapKeys(mi))
FROM t_compact
ORDER BY id;

SELECT '--- compact part type check ---';
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_compact' AND active;
SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_wide' AND active;

DROP TABLE t_wide;
DROP TABLE t_compact;
