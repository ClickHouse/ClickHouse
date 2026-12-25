SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;

SELECT '=== 1. Core normalization: UTF-8 sort, keep-first dedup, Wide/Compact, dynamic values, ineligible types ===';

DROP TABLE IF EXISTS t_norm_core;
CREATE TABLE t_norm_core
(
    id UInt64,
    m Map(String, Int64),
    mj Map(String, JSON),
    mv Map(String, Variant(Int64, String)),
    md Map(String, Dynamic),
    mi Map(Int64, String),
    mlc Map(LowCardinality(String), Int64),
    tup Tuple(m Map(String, Int64)),
    arr Array(Map(String, Int64)),
    dyn Dynamic,
    j JSON(m Map(String, Int64))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    propagate_types_serialization_versions_to_nested_types = 1,
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_norm_core
SELECT
    1,
    map('z', 10, 'a', 20, 'z', 999, 'a\0b', 30, 'π', 40, '', 5),
    map('z', '{"x":2}'::JSON, 'a', '{"x":1}'::JSON, 'z', '{"x":99}'::JSON),
    map('z', CAST('hi', 'Variant(Int64, String)'), 'a', CAST(toInt64(7), 'Variant(Int64, String)')),
    map('z', CAST('dyn_z', 'Dynamic'), 'a', CAST(toInt64(11), 'Dynamic')),
    map(toInt64(20), 'b', toInt64(5), 'a'),
    map(CAST('z', 'LowCardinality(String)'), 9, CAST('a', 'LowCardinality(String)'), 1),
    tuple(map('z', 1, 'a', 2)),
    [map('z', 1, 'a', 2)],
    CAST(map('z', toInt64(1), 'a', toInt64(2)), 'Dynamic'),
    CAST(tuple(map('z', toInt64(10), 'a', toInt64(20))) AS Tuple(m Map(String, Int64)))::JSON(m Map(String, Int64));

-- Top-level `Map(String, V)` columns are sorted & deduplicated; non-String and nested Maps stay untouched.
SELECT
    arrayMap(x -> hex(x), mapKeys(m)), m[''], m['a'], m['a\0b'], m['z'], m['π'], m['absent'],
    mapKeys(mj), mj['a'], mj['z'],
    mapKeys(mv), mv['a'], mv['z'],
    mapKeys(md), md['a'], md['z'],
    mapKeys(mi), mapKeys(mlc),
    mapKeys(tup.m), mapKeys(arr[1]),
    mapKeys(dyn.`Map(String, Int64)`),
    mapKeys(j.m)
FROM t_norm_core SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    arrayMap(x -> hex(x), mapKeys(m)), m[''], m['a'], m['a\0b'], m['z'], m['π'], m['absent'],
    mapKeys(mj), mj['a'], mj['z'],
    mapKeys(mv), mv['a'], mv['z'],
    mapKeys(md), md['a'], md['z'],
    mapKeys(mi), mapKeys(mlc),
    mapKeys(tup.m), mapKeys(arr[1]),
    mapKeys(dyn.`Map(String, Int64)`),
    mapKeys(j.m)
FROM t_norm_core SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_norm_core;

SELECT '=== 2. Binary search vs linear parity on basic and with_buckets (Wide & Compact) ===';

DROP TABLE IF EXISTS t_bsearch_basic;
DROP TABLE IF EXISTS t_bsearch_compact;
DROP TABLE IF EXISTS t_bsearch_buckets;

CREATE TABLE t_bsearch_basic (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

CREATE TABLE t_bsearch_compact (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1, min_bytes_for_wide_part = 1000000000;

CREATE TABLE t_bsearch_buckets (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets', map_normalize_keys = 1,
    max_buckets_in_map = 8, map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0, min_bytes_for_wide_part = 0;

INSERT INTO t_bsearch_basic
SELECT
    number AS id,
    multiIf(
        number % 8 = 0, CAST(map(), 'Map(String, Int64)'),
        number % 8 = 1, map('', toInt64(number)),
        number % 8 = 2, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(14 - i), 3, '0')), range(15)), arrayMap(i -> toInt64(number * 1000 + (14 - i)), range(15))),
        number % 8 = 3, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(15 - i), 3, '0')), range(16)), arrayMap(i -> toInt64(number * 1000 + (15 - i)), range(16))),
        number % 8 = 4, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(16 - i), 3, '0')), range(17)), arrayMap(i -> toInt64(number * 1000 + (16 - i)), range(17))),
        number % 8 = 5, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(63 - i), 3, '0')), range(64)), arrayMap(i -> toInt64(number * 1000 + (63 - i)), range(64))),
        number % 8 = 6, mapFromArrays(arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(127 - i), 3, '0')), range(128)), ['', 'a\0b', 'π']), arrayConcat(arrayMap(i -> toInt64(number * 1000 + (127 - i)), range(128)), [toInt64(1), toInt64(2), toInt64(3)])),
        mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(i + (number % 5)), 3, '0')), range(40)), arrayMap(i -> toInt64(number * 1000 + i), range(40)))
    )
FROM numbers(32);

INSERT INTO t_bsearch_compact SELECT * FROM t_bsearch_basic;
INSERT INTO t_bsearch_buckets SELECT * FROM t_bsearch_basic;

SELECT 'basic_wide_diffs', count() FROM
(
    SELECT id, m.`key_` v_e, m.`key_π` v_u, m.key_k_000 v0, m.key_k_014 v14, m.key_k_015 v15, m.key_k_016 v16, m.key_k_063 v63, m.key_k_127 v127, m.key_zzz vz
    FROM t_bsearch_basic
) a FULL OUTER JOIN (
    SELECT id, m[''] v_e, m['π'] v_u, m['k_000'] v0, m['k_014'] v14, m['k_015'] v15, m['k_016'] v16, m['k_063'] v63, m['k_127'] v127, m['zzz'] vz
    FROM t_bsearch_basic
) b USING (id)
WHERE (a.v_e, a.v_u, a.v0, a.v14, a.v15, a.v16, a.v63, a.v127, a.vz)
   != (b.v_e, b.v_u, b.v0, b.v14, b.v15, b.v16, b.v63, b.v127, b.vz);

SELECT 'basic_compact_diffs', count() FROM
(
    SELECT id, m.`key_` v_e, m.`key_π` v_u, m.key_k_000 v0, m.key_k_015 v15, m.key_k_016 v16, m.key_k_127 v127, m.key_zzz vz
    FROM t_bsearch_compact
) a FULL OUTER JOIN (
    SELECT id, m[''] v_e, m['π'] v_u, m['k_000'] v0, m['k_015'] v15, m['k_016'] v16, m['k_127'] v127, m['zzz'] vz
    FROM t_bsearch_compact
) b USING (id)
WHERE (a.v_e, a.v_u, a.v0, a.v15, a.v16, a.v127, a.vz)
   != (b.v_e, b.v_u, b.v0, b.v15, b.v16, b.v127, b.vz);

SELECT 'buckets_diffs', count() FROM
(
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_015'] v15, m['k_016'] v16, m['k_127'] v127, m['zzz'] vz
    FROM t_bsearch_buckets SETTINGS optimize_functions_to_subcolumns = 1
) a FULL OUTER JOIN (
    SELECT id, m[''] v_e, m['a\0b'] v_n, m['π'] v_u, m['k_000'] v0, m['k_015'] v15, m['k_016'] v16, m['k_127'] v127, m['zzz'] vz
    FROM t_bsearch_buckets SETTINGS optimize_functions_to_subcolumns = 0
) b USING (id)
WHERE (a.v_e, a.v_n, a.v_u, a.v0, a.v15, a.v16, a.v127, a.vz)
   != (b.v_e, b.v_n, b.v_u, b.v0, b.v15, b.v16, b.v127, b.vz);

DROP TABLE t_bsearch_basic;
DROP TABLE t_bsearch_compact;
DROP TABLE t_bsearch_buckets;

SELECT '=== 3. Subcolumn rewrite stays restricted to with_buckets; explicit key subcolumn works on basic ===';

DROP TABLE IF EXISTS t_ana_basic;
DROP TABLE IF EXISTS t_ana_buckets;

CREATE TABLE t_ana_basic (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1, min_bytes_for_wide_part = 0;
INSERT INTO t_ana_basic VALUES (1, {'z': 1, 'a': 10});

CREATE TABLE t_ana_buckets (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets', map_normalize_keys = 1,
    max_buckets_in_map = 4, map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_ana_buckets VALUES (1, {'z': 1, 'a': 10});

-- 3a. `basic` + `map_normalize_keys = 1` does NOT rewrite `m['a']` to `m.key_a`.
SELECT countIf(explain LIKE '%m.key_a%') FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_ana_basic);
SELECT m.key_a, m['a'], m.key_z, m['z'] FROM t_ana_basic;
-- 3b. `with_buckets` + `map_normalize_keys = 1` rewrites `m['a']` to `m.key_a`.
SELECT countIf(explain LIKE '%m.key_a%') > 0 FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_ana_buckets);
SELECT m['a'], m['z'] FROM t_ana_buckets;

DROP TABLE t_ana_basic;
DROP TABLE t_ana_buckets;

SELECT '=== 4. Specialized engines: AggregatingMergeTree (sumMap) + optimize_on_insert ===';

DROP TABLE IF EXISTS t_agg_map;
CREATE TABLE t_agg_map (id UInt64, sm SimpleAggregateFunction(sumMap, Map(String, Int64)))
ENGINE = AggregatingMergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_agg_map;
INSERT INTO t_agg_map SETTINGS optimize_on_insert = 1 VALUES (1, {'z': 5, 'a': 10}), (1, {'m': 3, 'a': 2});
INSERT INTO t_agg_map VALUES (1, {'b': 7, 'z': 4});
SYSTEM START MERGES t_agg_map;
OPTIMIZE TABLE t_agg_map FINAL;
SELECT id, mapKeys(sm), sm['a'], sm['b'], sm['m'], sm['z'] FROM t_agg_map;
DROP TABLE t_agg_map;

-- Nested Tuple Map in ORDER BY with optimize_on_insert=1 must keep primary index aligned with stored tuple values.
DROP TABLE IF EXISTS t_nested_order_key;
CREATE TABLE t_nested_order_key (id UInt64, t Tuple(m Map(String, UInt64)))
ENGINE = ReplacingMergeTree ORDER BY t.m
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1,
    index_granularity = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_nested_order_key SETTINGS optimize_on_insert = 1
VALUES (1, ({'z': 1, 'a': 2},)), (2, ({'y': 3, 'b': 4},));

SELECT id, t.m FROM t_nested_order_key ORDER BY id SETTINGS optimize_read_in_order = 0;
SELECT `t.m`
FROM mergeTreeIndex(currentDatabase(), 't_nested_order_key')
WHERE rows_in_granule > 0 ORDER BY `t.m`;
SELECT id FROM t_nested_order_key WHERE t.m = map('z', toUInt64(1), 'a', toUInt64(2));
DROP TABLE t_nested_order_key;
