SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_special_keys;
DROP TABLE IF EXISTS t_types;
DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_proj;
DROP TABLE IF EXISTS t_ttl;
DROP TABLE IF EXISTS t_alter;
DROP TABLE IF EXISTS t_empty;

SELECT '--- 1. Special keys (empty, dots, spaces, quotes, unicode, escape chars, long key) ---';
CREATE TABLE t_special_keys
(
    id UInt64,
    m Map(String, String),
    k String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 2,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_special_keys VALUES
    (1, {'': 'empty_val', 'a.b.c': 'dotted', 'hello world': 'spaced'}, 'a.b.c'),
    (2, {'a''b': 'quoted', '中文键': '中文值', 'a%2Eb': 'percent', 'k\tk': 'tab'}, '中文键'),
    (3, map(repeat('z', 300), 'long_val'), 'missing'),
    (4, map(), 'a.b.c');

SELECT id, m[''], m['a.b.c'], m['hello world'], m['a''b'], m['中文键'], m['a%2Eb'], m['k\tk'], m[repeat('z', 300)],
       m[k], length(m), empty(m), notEmpty(m)
FROM t_special_keys ORDER BY id;

SELECT count() FROM t_special_keys WHERE m['a.b.c'] = 'dotted';
SELECT count() FROM t_special_keys WHERE m['中文键'] = '中文值';
SELECT count() FROM t_special_keys WHERE mapContains(m, '');

SELECT '--- 2. Diverse value types (Nullable, LowCardinality, DateTime64, Array, Tuple) ---';
CREATE TABLE t_types
(
    id UInt64,
    m_ns Map(String, Nullable(String)),
    m_lc Map(String, LowCardinality(String)),
    m_dt Map(String, DateTime64(3, 'UTC')),
    m_ai Map(String, Array(Int64)),
    m_tp Map(String, Tuple(UInt32, String))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 2,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_types VALUES
    (1, {'k': NULL, 's': 'ok'}, {'k': 'lc1'}, {'t': '2026-01-01 00:00:00.123'}, {'a': [1, 2, 3]}, {'p': (10, 'ten')}),
    (2, {'s': 'ok2'}, {'k': 'lc2'}, {'t': '2026-06-15 12:30:45.678'}, {'a': []}, {'p': (20, 'twenty')});

SELECT id, m_ns['k'], mapContains(m_ns, 'k'), m_ns['s'], m_lc['k'], m_dt['t'], m_ai['a'], m_tp['p']
FROM t_types ORDER BY id;

SELECT '--- 3. Nested containers: Tuple(k, Map) and Array(Map) ---';
CREATE TABLE t_nested
(
    id UInt64,
    t Tuple(tag String, m Map(String, Int64)),
    am Array(Map(String, String))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 2,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    -- `Array` downgrades its nested `Map` to basic, even when type settings propagate.
    propagate_types_serialization_versions_to_nested_types = 1,
    map_normalize_keys = 1;

INSERT INTO t_nested VALUES
    (1, ('t1', {'x': 10, 'y': 20}), [{'a': '1'}, {'b': '2'}]),
    (2, ('t2', {}), []),
    (3, ('t3', {'x': 30}), [{'a': '3', 'c': '4'}]);

SELECT id, t.tag, t.m, t.m['x'], am FROM t_nested ORDER BY id;

SELECT '--- 4. Projections on key_index table ---';
CREATE TABLE t_proj
(
    id UInt64,
    grp UInt32,
    m Map(String, Int64),
    PROJECTION p_by_grp (SELECT id, grp ORDER BY grp, id)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 4,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

ALTER TABLE t_proj ADD PROJECTION p_map (SELECT id, grp, m ORDER BY grp, id); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_proj ADD PROJECTION p_mv_normal (SELECT id, grp, m['v'] AS mv ORDER BY grp, id); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_proj ADD PROJECTION p_mv_agg (SELECT grp, sum(m['v']) GROUP BY grp);
INSERT INTO t_proj SELECT number, number % 3, map('v', toInt64(number)) FROM numbers(12);
SELECT grp, sum(id) FROM t_proj WHERE grp = 1 GROUP BY grp
SETTINGS optimize_use_projections = 1, preferred_optimize_projection_name = 'p_by_grp', force_optimize_projection_name = 'p_by_grp';
SELECT grp, sum(m['v']) FROM t_proj WHERE grp = 1 GROUP BY grp SETTINGS optimize_use_projections = 0;

SELECT '--- 5. TTL DELETE on key_index table ---';
CREATE TABLE t_ttl
(
    id UInt64,
    d Date,
    m Map(String, String)
)
ENGINE = MergeTree
ORDER BY id
TTL d + INTERVAL 1 DAY DELETE
SETTINGS
    index_granularity = 2,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_ttl VALUES
    (1, '2000-01-01', {'a': 'expired'}),
    (2, '2099-01-01', {'a': 'alive'});
OPTIMIZE TABLE t_ttl FINAL;
SELECT id, m['a'] FROM t_ttl ORDER BY id;

SELECT '--- 6. ALTER ADD/RENAME/CLEAR/DROP COLUMN + lightweight DELETE ---';
CREATE TABLE t_alter
(
    id UInt64,
    m Map(String, Int64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 2,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_alter VALUES (1, {'a': 10}), (2, {'a': 20}), (3, {'b': 30});
ALTER TABLE t_alter ADD COLUMN m2 Map(String, Int64) DEFAULT map('def', toInt64(id * 100));
INSERT INTO t_alter VALUES (4, {'a': 40}, {'def': 999, 'extra': 7});
SELECT id, m['a'], m2['def'], m2['extra'] FROM t_alter ORDER BY id;
OPTIMIZE TABLE t_alter FINAL;
SELECT id, m['a'], m2['def'], m2['extra'] FROM t_alter ORDER BY id;

DELETE FROM t_alter WHERE id = 2;
SELECT id, m['a'], m2['def'] FROM t_alter ORDER BY id;

ALTER TABLE t_alter CLEAR COLUMN m2;
SELECT id, m['a'], m2 FROM t_alter ORDER BY id;
ALTER TABLE t_alter DROP COLUMN m2;
SELECT id, m['a'] FROM t_alter ORDER BY id;

SELECT '--- 7. Empty table and all-empty-maps part ---';
CREATE TABLE t_empty
(
    id UInt64,
    m Map(String, String)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 4,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

SELECT count() FROM t_empty WHERE m['a'] = 'x';
INSERT INTO t_empty SELECT number, map() FROM numbers(8);
SELECT count(), countIf(m['a'] = 'x'), countIf(mapContains(m, 'a')), sum(length(m)) FROM t_empty;
SELECT count() FROM t_empty WHERE m['a'] = 'x';

DROP TABLE t_empty;
DROP TABLE t_alter;
DROP TABLE t_ttl;
DROP TABLE t_proj;
DROP TABLE t_nested;
DROP TABLE t_types;
DROP TABLE t_special_keys;
