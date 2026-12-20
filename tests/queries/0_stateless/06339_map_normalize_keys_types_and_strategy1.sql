SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

SELECT '=== 1. Non-String comparable keys: normalization, key_<k>, exists_<k>, coercions ===';

DROP TABLE IF EXISTS t_cmp_keys;
CREATE TABLE t_cmp_keys
(
    id UInt64,
    mi Map(Int64, String),
    mu Map(UInt64, Int64),
    mi8 Map(Int8, String),
    mf Map(Float64, Int64),
    muuid Map(UUID, String),
    mfs Map(FixedString(4), Int64),
    mlc Map(LowCardinality(String), Int64),
    me Map(Enum8('a' = 1, 'b' = 2, 'c' = 3), Int64),
    mt Map(Tuple(Int64, String), Int64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_cmp_keys VALUES
(
    1,
    map(toInt64(20), 'twenty', toInt64(-5), 'neg5', toInt64(20), 'dup20', toInt64(0), 'zero'),
    map(toUInt64(30), 300, toUInt64(5), 50, toUInt64(30), 999),
    map(toInt8(10), 'ten', toInt8(-2), 'neg2'),
    map(nan, 99, toFloat64(1.5), 15, toFloat64(-0.0), 1, toFloat64(0.0), 888, nan, 777, toFloat64(-2.5), 25),
    map(toUUID('ffffffff-ffff-ffff-ffff-ffffffffffff'), 'hi', toUUID('00000000-0000-0000-0000-000000000001'), 'lo'),
    map(toFixedString('b\0\0\0', 4), 2, toFixedString('a\0\0\0', 4), 1, toFixedString('b\0\0\0', 4), 99, toFixedString('abcd', 4), 3),
    map(CAST('z', 'LowCardinality(String)'), 9, CAST('a', 'LowCardinality(String)'), 1, CAST('z', 'LowCardinality(String)'), 99),
    map(CAST('c', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), 30, CAST('a', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), 10),
    map((toInt64(2), 'a'), 20, (toInt64(1), 'b'), 12, (toInt64(1), 'a'), 11, (toInt64(1), 'b'), 999)
);

-- Verify canonical ascending key order and keep-first deduplication for all comparable key types.
SELECT
    mapKeys(mi),
    mapKeys(mu),
    mapKeys(mi8),
    arrayMap(x -> toString(x), mapKeys(mf)),
    mapKeys(muuid),
    arrayMap(x -> hex(x), mapKeys(mfs)),
    mapKeys(mlc),
    mapKeys(me),
    mapKeys(mt)
FROM t_cmp_keys;

-- Verify `key_<k>` and `exists_<k>` rewrites for non-String comparable keys.
SELECT
    countIf(explain LIKE '%mi.key_-5%') > 0,
    countIf(explain LIKE '%mi.exists_20%') > 0,
    countIf(explain LIKE '%mu.key_5%') > 0,
    countIf(explain LIKE '%muuid.key_00000000-0000-0000-0000-000000000001%') > 0,
    countIf(explain LIKE '%mfs.key_abcd%') > 0,
    countIf(explain LIKE '%mlc.key_a%') > 0,
    countIf(explain LIKE '%me.key_a%') > 0,
    countIf(explain LIKE '%me.exists_c%') > 0,
    countIf(explain LIKE '%mt.exists_(1,\'b\')%') > 0,
    countIf(explain LIKE '%mf.exists_1.5%') > 0
FROM (
    EXPLAIN actions = 1
    SELECT
        mi[-5], mapContains(mi, 20), mu[5],
        muuid[toUUID('00000000-0000-0000-0000-000000000001')],
        mfs['abcd'], mlc['a'], me['a'], mapContains(me, 'c'),
        mapContains(mt, (1, 'b')), mapContains(mf, 1.5)
    FROM t_cmp_keys
);

-- Results with `optimize_functions_to_subcolumns = 1` vs `0` must be identical.
SELECT
    mi[-5], mi[0], mi[20], mi[999], mapContains(mi, 20), mapContains(mi, 999),
    mu[5], mu[30], muuid[toUUID('00000000-0000-0000-0000-000000000001')],
    mfs[toFixedString('b\0\0\0', 4)], mfs['abcd'], mfs['ab'],
    mlc['a'], mlc['z'], mlc['missing'],
    me['a'], me['b'], me['c'], mapContains(me, 'c'),
    mapContains(mt, (1, 'a')), mapContains(mt, (1, 'b')), mapContains(mt, (9, 'x')),
    mapContains(mf, 1.5), mapContains(mf, 0.0), mapContains(mf, nan), mapContains(mf, 9.9)
FROM t_cmp_keys SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    mi[-5], mi[0], mi[20], mi[999], mapContains(mi, 20), mapContains(mi, 999),
    mu[5], mu[30], muuid[toUUID('00000000-0000-0000-0000-000000000001')],
    mfs[toFixedString('b\0\0\0', 4)], mfs['abcd'], mfs['ab'],
    mlc['a'], mlc['z'], mlc['missing'],
    me['a'], me['b'], me['c'], mapContains(me, 'c'),
    mapContains(mt, (1, 'a')), mapContains(mt, (1, 'b')), mapContains(mt, (9, 'x')),
    mapContains(mf, 1.5), mapContains(mf, 0.0), mapContains(mf, nan), mapContains(mf, 9.9)
FROM t_cmp_keys SETTINGS optimize_functions_to_subcolumns = 0;

-- Out-of-range integer literals, shorter FixedString literals, and NaN float literals must NOT be rewritten falsely.
SELECT countIf(explain LIKE '%mu.exists_%' OR explain LIKE '%mi8.key_%' OR explain LIKE '%mfs.key_ab%' OR explain LIKE '%mf.exists_%')
FROM (
    EXPLAIN actions = 1
    SELECT mapContains(mu, -1), mi8[1000], mfs['ab'], mapContains(mf, nan) FROM t_cmp_keys
);
SELECT mapContains(mu, -1), mapContains(mi8, 1000), mfs['ab'] FROM t_cmp_keys SETTINGS optimize_functions_to_subcolumns = 1;
SELECT mapContains(mu, -1), mapContains(mi8, 1000), mfs['ab'] FROM t_cmp_keys SETTINGS optimize_functions_to_subcolumns = 0;

-- Invalid `arrayElement` key types must still throw `ILLEGAL_TYPE_OF_ARGUMENT` (not silently rewritten).
SELECT mi['20'] FROM t_cmp_keys; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mt[(1, 'a')] FROM t_cmp_keys; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mf[1.5] FROM t_cmp_keys; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE t_cmp_keys;

SELECT '=== 2. Key-type evolution String -> Int64 re-normalizes on merge ===';

DROP TABLE IF EXISTS t_key_evo;
CREATE TABLE t_key_evo (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

-- Stored in String order: ['10', '2', '9']
INSERT INTO t_key_evo VALUES (1, {'9': 90, '2': 20, '10': 100});
ALTER TABLE t_key_evo MODIFY COLUMN m Map(Int64, Int64) SETTINGS alter_sync = 0;

-- Pre-merge read (cross-type cast lookup) matches opt=1 vs opt=0.
SELECT id, m[2], m[9], m[10], mapContains(m, 2), mapContains(m, 99) FROM t_key_evo SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m[2], m[9], m[10], mapContains(m, 2), mapContains(m, 99) FROM t_key_evo SETTINGS optimize_functions_to_subcolumns = 0;

-- Insert second part and merge -> keys MUST re-sort into numeric order [2, 9, 10]!
INSERT INTO t_key_evo VALUES (2, {100: 1, 3: 2});
OPTIMIZE TABLE t_key_evo FINAL;
SELECT id, mapKeys(m), m[2], m[10], m[3], m[100] FROM t_key_evo ORDER BY id;
DROP TABLE t_key_evo;

SELECT '=== 3. Dynamic/Variant/JSON value types & non-comparable/dynamic key exclusion & auto-truncation ===';

DROP TABLE IF EXISTS t_dyn_vals;
CREATE TABLE t_dyn_vals
(
    id UInt64,
    mj Map(String, JSON),
    mv Map(String, Variant(Int64, String)),
    md Map(String, Dynamic),
    mij Map(Int64, JSON),
    -- Ineligible key types & nested runtime Map inside Dynamic/JSON must never fail or assume sorted keys.
    mdk Map(Dynamic, Int64),
    mjk Map(JSON, Int64),
    ma Map(AggregateFunction(sum, UInt64), Int64),
    mva Map(Variant(AggregateFunction(sum, UInt64), Int64), Int64),
    dyn Dynamic,
    j JSON(m Map(String, Int64))
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    propagate_types_serialization_versions_to_nested_types = 1,
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_dyn_vals
SELECT
    1,
    map('z', '{"x":2}'::JSON, 'a', '{"x":1}'::JSON, 'z', '{"x":99}'::JSON),
    map('z', CAST('hi', 'Variant(Int64, String)'), 'a', CAST(toInt64(7), 'Variant(Int64, String)')),
    map('z', CAST('dyn_z', 'Dynamic'), 'a', CAST(toInt64(11), 'Dynamic')),
    map(toInt64(20), '{"k":20}'::JSON, toInt64(3), '{"k":3}'::JSON),
    map(CAST('k2', 'Dynamic'), toInt64(2), CAST(toInt64(1), 'Dynamic'), toInt64(1)),
    map('{"b":2}'::JSON, toInt64(2), '{"a":1}'::JSON, toInt64(1)),
    map(initializeAggregation('sumState', toUInt64(10)), toInt64(1), initializeAggregation('sumState', toUInt64(20)), toInt64(2)),
    map(CAST(initializeAggregation('sumState', toUInt64(5)), 'Variant(AggregateFunction(sum, UInt64), Int64)'), toInt64(1)),
    CAST(map('z', toInt64(1), 'a', toInt64(2), 'm', toInt64(3)), 'Dynamic'),
    CAST(tuple(map('z', toInt64(10), 'a', toInt64(20), 'm', toInt64(30))) AS Tuple(m Map(String, Int64)))::JSON(m Map(String, Int64));

-- Eligible Maps with JSON/Variant/Dynamic values are sorted & deduplicated; runtime Map in Dynamic/JSON stays untouched.
SELECT
    mapKeys(mj), mj['a'], mj['z'], mapContains(mj, 'a'),
    mapKeys(mv), mv['a'], mv['z'],
    mapKeys(md), md['a'], md['z'],
    mapKeys(mij), mij[3], mij[20],
    mapKeys(dyn.`Map(String, Int64)`),
    mapKeys(j.m), j.m['a'], j.m['z'],
    length(mdk), length(mjk), length(ma), length(mva)
FROM t_dyn_vals SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    mapKeys(mj), mj['a'], mj['z'], mapContains(mj, 'a'),
    mapKeys(mv), mv['a'], mv['z'],
    mapKeys(md), md['a'], md['z'],
    mapKeys(mij), mij[3], mij[20],
    mapKeys(dyn.`Map(String, Int64)`),
    mapKeys(j.m), j.m['a'], j.m['z'],
    length(mdk), length(mjk), length(ma), length(mva)
FROM t_dyn_vals SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_dyn_vals;

SELECT '=== 4. AggregatingMergeTree SimpleAggregateFunction(sumMap, Map(Int64/UUID, Int64)) post-merge normalization ===';

DROP TABLE IF EXISTS t_agg_cmp;
CREATE TABLE t_agg_cmp
(
    id UInt64,
    smi SimpleAggregateFunction(sumMap, Map(Int64, Int64)),
    smu SimpleAggregateFunction(sumMap, Map(UUID, Int64))
)
ENGINE = AggregatingMergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_agg_cmp;
INSERT INTO t_agg_cmp VALUES
    (1, map(toInt64(20), 5, toInt64(-5), 10), map(toUUID('ffffffff-ffff-ffff-ffff-ffffffffffff'), 1));
INSERT INTO t_agg_cmp VALUES
    (1, map(toInt64(0), 3, toInt64(20), 20, toInt64(-5), 7), map(toUUID('00000000-0000-0000-0000-000000000001'), 2, toUUID('ffffffff-ffff-ffff-ffff-ffffffffffff'), 4));
SYSTEM START MERGES t_agg_cmp;
OPTIMIZE TABLE t_agg_cmp FINAL;
SELECT
    mapKeys(smi), smi[-5], smi[0], smi[20], mapContains(smi, 20), mapContains(smi, 99),
    mapKeys(smu), smu[toUUID('00000000-0000-0000-0000-000000000001')], smu[toUUID('ffffffff-ffff-ffff-ffff-ffffffffffff')]
FROM t_agg_cmp;
DROP TABLE t_agg_cmp;

SELECT '=== 5. Strategy 1: with_buckets (map_normalize_keys=0) exists_<k> + filter_only ===';

DROP TABLE IF EXISTS t_buckets_s1;
CREATE TABLE t_buckets_s1 (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_normalize_keys = 0,
    max_buckets_in_map = 8,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0;

INSERT INTO t_buckets_s1 VALUES
    (1, {'z': 'vz', 'a': 'va', 'z': 'dup'}),
    (2, {'b': 'vb'}),
    (3, {'a': 'va3', 'c': 'vc3'});

-- `with_buckets` with `map_normalize_keys=0` rewrites `mapContains` -> `m.exists_<k>`, keeps insertion order on `m`,
-- and permits both `m.exists_<k>` and `m.key_<k>` in `filter_only` (single-bucket PREWHERE).
SELECT countIf(explain LIKE '%m.exists_a%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'a') FROM t_buckets_s1);
SELECT countIf(explain LIKE '%m.exists_a%') > 0 FROM (EXPLAIN actions = 1 SELECT m FROM t_buckets_s1 WHERE mapContains(m, 'a'));
SELECT countIf(explain LIKE '%m.key_a%') > 0 FROM (EXPLAIN actions = 1 SELECT m FROM t_buckets_s1 WHERE m['a'] = 'va');
SELECT id, m, mapContains(m, 'a'), m['z'] FROM t_buckets_s1 WHERE mapContains(m, 'a') ORDER BY id;

DROP TABLE t_buckets_s1;

SELECT '=== 6. basic + map_normalize_keys=1 filter_only anti-double-read ===';

DROP TABLE IF EXISTS t_basic_nr;
CREATE TABLE t_basic_nr (id UInt64, m Map(String, Int64), t Tuple(x UInt64, m Map(String, Int64)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_basic_nr VALUES (1, {'z': 1, 'a': 10}, (1, {'k': 5})), (2, {'b': 2}, (2, {'k': 9}));

-- 6a. `SELECT m ... WHERE m['a'] = 10` on `basic` MUST NOT emit `m.key_a` (avoids 2x full-Map read across PREWHERE + main).
SELECT countIf(explain LIKE '%m.key_a%') FROM (EXPLAIN actions = 1 SELECT m FROM t_basic_nr WHERE m['a'] = 10);
-- 6b. `SELECT m ... WHERE mapContains(m, 'a')` on `basic` SHOULD emit `m.exists_a` (keys-only PREWHERE skips `values`).
SELECT countIf(explain LIKE '%m.exists_a%') > 0 FROM (EXPLAIN actions = 1 SELECT m FROM t_basic_nr WHERE mapContains(m, 'a'));
-- 6c. Combined `mapContains` + `m['a']` in `WHERE` alongside `SELECT m`: emit `m.exists_a`, NEVER `m.key_a`.
SELECT countIf(explain LIKE '%m.exists_a%') > 0, countIf(explain LIKE '%m.key_a%')
FROM (EXPLAIN actions = 1 SELECT m FROM t_basic_nr WHERE mapContains(m, 'a') AND m['a'] = 10);
-- 6d. Chained `tupleElement(t, 'm')['k']` alongside `SELECT t` on `basic`: MUST NOT emit `t.m.key_k`.
SELECT countIf(explain LIKE '%t.m.key_k%') FROM (EXPLAIN actions = 1 SELECT t FROM t_basic_nr WHERE tupleElement(t, 'm')['k'] = 5);
-- 6e. Pure subcolumn query (`everywhere`) on `basic` STILL emits `m.key_a` and `t.m.key_k`.
SELECT countIf(explain LIKE '%m.key_a%') > 0, countIf(explain LIKE '%t.m.key_k%') > 0
FROM (EXPLAIN actions = 1 SELECT m['a'], tupleElement(t, 'm')['k'] FROM t_basic_nr WHERE m['a'] = 10);

SELECT id, m, t FROM t_basic_nr WHERE mapContains(m, 'a') AND m['a'] = 10 ORDER BY id;
DROP TABLE t_basic_nr;

SELECT '=== 7. Composite Tuple/Array keys with temporal or Enum elements preserve mapContains semantics ===';

DROP TABLE IF EXISTS t_cmp_composite;
CREATE TABLE t_cmp_composite
(
    md Map(Tuple(Date32), UInt8),
    me Map(Tuple(Enum8('a' = 1, 'b' = 2)), UInt8),
    ma Map(Array(Date32), UInt8)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_cmp_composite
SELECT
    map(tuple(toDate32('1970-01-02')), toUInt8(1)),
    map(tuple(CAST('b', 'Enum8(\'a\' = 1, \'b\' = 2)')), toUInt8(1)),
    map([toDate32('1970-01-02')], toUInt8(1));

SELECT
    mapContains(md, tuple(toDateTime('1970-01-02 00:00:00', 'UTC'))),
    mapContains(me, tuple('b')),
    mapContains(ma, [toDateTime('1970-01-02 00:00:00', 'UTC')])
FROM t_cmp_composite SETTINGS optimize_functions_to_subcolumns = 1, session_timezone = 'UTC';

SELECT
    mapContains(md, tuple(toDateTime('1970-01-02 00:00:00', 'UTC'))),
    mapContains(me, tuple('b')),
    mapContains(ma, [toDateTime('1970-01-02 00:00:00', 'UTC')])
FROM t_cmp_composite SETTINGS optimize_functions_to_subcolumns = 0, session_timezone = 'UTC';

DROP TABLE t_cmp_composite;

SELECT '=== 8. Nested exists_<k> / key_<k> across ALTER MODIFY COLUMN key-type changes ===';

SET enable_nullable_tuple_type = 1;

-- 8a. Memory engine: Array(Map), Nullable(Tuple(Map)), Map(String, Map), forward (UInt32 -> String) and reverse (String -> UInt32).
DROP TABLE IF EXISTS t_nested_cast_mem;
CREATE TABLE t_nested_cast_mem
(
    id UInt64,
    a Array(Map(UInt32, Int64)),
    nt Nullable(Tuple(m Map(UInt32, Int64))),
    nm Map(String, Map(UInt32, Int64)),
    rev Array(Map(String, Int64))
)
ENGINE = Memory;

INSERT INTO t_nested_cast_mem VALUES
    (1, [{1: 100}], ({1: 100}), {'k': {1: 100}}, [{'01': 100}]),
    (2, [], NULL, {}, [{'2': 200}]);

ALTER TABLE t_nested_cast_mem
    MODIFY COLUMN a Array(Map(String, Int64)),
    MODIFY COLUMN nt Nullable(Tuple(m Map(String, Int64))),
    MODIFY COLUMN nm Map(String, Map(String, Int64)),
    MODIFY COLUMN rev Array(Map(UInt32, Int64));

SELECT
    id,
    a.exists_01, arrayMap(m -> mapContains(m, '01'), a),
    a.exists_1, arrayMap(m -> mapContains(m, '1'), a),
    a.key_01, arrayMap(m -> m['01'], a),
    nt.m.exists_01, if(isNull(nt), NULL, mapContains(assumeNotNull(nt).m, '01')),
    nt.m.exists_1, if(isNull(nt), NULL, mapContains(assumeNotNull(nt).m, '1')),
    nm.values.exists_01, arrayMap(m -> mapContains(m, '01'), nm.values),
    nm.values.exists_1, arrayMap(m -> mapContains(m, '1'), nm.values),
    rev.exists_1, arrayMap(m -> mapContains(m, 1), rev),
    rev.key_1, arrayMap(m -> m[1], rev)
FROM t_nested_cast_mem ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_nested_cast_mem;

-- 8b. MergeTree Wide part, Compact part (with substream marks), and Compact part (without substream marks).
DROP TABLE IF EXISTS t_nested_cast_wide;
CREATE TABLE t_nested_cast_wide
(
    id UInt64,
    a Array(Map(UInt32, Int64)),
    nt Nullable(Tuple(m Map(UInt32, Int64))),
    nm Map(String, Map(UInt32, Int64)),
    rev Array(Map(String, Int64))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_nested_cast_wide VALUES
    (1, [{1: 100}], ({1: 100}), {'k': {1: 100}}, [{'01': 100}]),
    (2, [], NULL, {}, [{'2': 200}]);

SYSTEM STOP MERGES t_nested_cast_wide;
ALTER TABLE t_nested_cast_wide
    MODIFY COLUMN a Array(Map(String, Int64)),
    MODIFY COLUMN nt Nullable(Tuple(m Map(String, Int64))),
    MODIFY COLUMN nm Map(String, Map(String, Int64)),
    MODIFY COLUMN rev Array(Map(UInt32, Int64))
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT
    id,
    a.exists_01, arrayMap(m -> mapContains(m, '01'), a),
    a.exists_1, a.exists_abc,
    nt.m.exists_01, nt.m.exists_1,
    nm.values.exists_01, nm.values.exists_1,
    rev.exists_1, arrayMap(m -> mapContains(m, 1), rev)
FROM t_nested_cast_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_nested_cast_wide;
DROP TABLE t_nested_cast_wide;

DROP TABLE IF EXISTS t_nested_cast_compact_marks;
CREATE TABLE t_nested_cast_compact_marks
(
    id UInt64,
    a Array(Map(UInt32, Int64)),
    nt Nullable(Tuple(m Map(UInt32, Int64))),
    nm Map(String, Map(UInt32, Int64)),
    rev Array(Map(String, Int64))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, write_marks_for_substreams_in_compact_parts = 1, serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_nested_cast_compact_marks VALUES
    (1, [{1: 100}], ({1: 100}), {'k': {1: 100}}, [{'01': 100}]),
    (2, [], NULL, {}, [{'2': 200}]);

SYSTEM STOP MERGES t_nested_cast_compact_marks;
ALTER TABLE t_nested_cast_compact_marks
    MODIFY COLUMN a Array(Map(String, Int64)),
    MODIFY COLUMN nt Nullable(Tuple(m Map(String, Int64))),
    MODIFY COLUMN nm Map(String, Map(String, Int64)),
    MODIFY COLUMN rev Array(Map(UInt32, Int64))
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT
    id,
    a.exists_01, arrayMap(m -> mapContains(m, '01'), a),
    a.exists_1, a.exists_abc,
    nt.m.exists_01, nt.m.exists_1,
    nm.values.exists_01, nm.values.exists_1,
    rev.exists_1, arrayMap(m -> mapContains(m, 1), rev)
FROM t_nested_cast_compact_marks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_nested_cast_compact_marks;
DROP TABLE t_nested_cast_compact_marks;

DROP TABLE IF EXISTS t_nested_cast_compact_nomarks;
CREATE TABLE t_nested_cast_compact_nomarks
(
    id UInt64,
    a Array(Map(UInt32, Int64)),
    nt Nullable(Tuple(m Map(UInt32, Int64))),
    nm Map(String, Map(UInt32, Int64)),
    rev Array(Map(String, Int64))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 100000000, write_marks_for_substreams_in_compact_parts = 0, serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_nested_cast_compact_nomarks VALUES
    (1, [{1: 100}], ({1: 100}), {'k': {1: 100}}, [{'01': 100}]),
    (2, [], NULL, {}, [{'2': 200}]);

SYSTEM STOP MERGES t_nested_cast_compact_nomarks;
ALTER TABLE t_nested_cast_compact_nomarks
    MODIFY COLUMN a Array(Map(String, Int64)),
    MODIFY COLUMN nt Nullable(Tuple(m Map(String, Int64))),
    MODIFY COLUMN nm Map(String, Map(String, Int64)),
    MODIFY COLUMN rev Array(Map(UInt32, Int64))
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT
    id,
    a.exists_01, arrayMap(m -> mapContains(m, '01'), a),
    a.exists_1, a.exists_abc,
    nt.m.exists_01, nt.m.exists_1,
    nm.values.exists_01, nm.values.exists_1,
    rev.exists_1, arrayMap(m -> mapContains(m, 1), rev)
FROM t_nested_cast_compact_nomarks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_nested_cast_compact_nomarks;
DROP TABLE t_nested_cast_compact_nomarks;

SELECT '=== 9. Wrapped string / FixedString / Enum mapContains needle parity (basic + with_buckets) ===';

DROP TABLE IF EXISTS t_str_needles_norm;
DROP TABLE IF EXISTS t_str_needles_buckets;

CREATE TABLE t_str_needles_norm
(
    id UInt8,
    m_str Map(String, UInt8),
    m_lc Map(LowCardinality(String), UInt8),
    m_fs Map(FixedString(2), UInt8),
    m_lc_fs Map(LowCardinality(FixedString(2)), UInt8),
    m_enum Map(Enum8('a' = 1, 'a\0' = 2), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1;

CREATE TABLE t_str_needles_buckets
(
    id UInt8,
    m_str Map(String, UInt8),
    m_lc Map(LowCardinality(String), UInt8),
    m_fs Map(FixedString(2), UInt8),
    m_lc_fs Map(LowCardinality(FixedString(2)), UInt8),
    m_enum Map(Enum8('a' = 1, 'a\0' = 2), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_normalize_keys = 0;

INSERT INTO t_str_needles_norm VALUES
    (1, {'a': 7}, {'a': 7}, {'a': 7}, {'a': 7}, {'a': 7}),
    (2, {'a\0': 9}, {'a\0': 9}, {'ab': 9}, {'ab': 9}, {'a\0': 9});
INSERT INTO t_str_needles_buckets SELECT * FROM t_str_needles_norm;

-- Cross-type FixedString / String / Enum `mapContains` must match `opt=0` identically on both tables.
SELECT id,
    mapContains(m_str, toFixedString('a', 2)),
    mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_str, toLowCardinality(CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))),
    mapContains(m_lc, toFixedString('a', 2)),
    mapContains(m_lc, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_fs, 'a'),
    mapContains(m_fs, 'a\0'),
    mapContains(m_lc_fs, 'a'),
    mapContains(m_enum, toFixedString('a', 2)),
    mapContains(m_enum, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))
FROM t_str_needles_norm ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT id,
    mapContains(m_str, toFixedString('a', 2)),
    mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_str, toLowCardinality(CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))),
    mapContains(m_lc, toFixedString('a', 2)),
    mapContains(m_lc, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_fs, 'a'),
    mapContains(m_fs, 'a\0'),
    mapContains(m_lc_fs, 'a'),
    mapContains(m_enum, toFixedString('a', 2)),
    mapContains(m_enum, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))
FROM t_str_needles_norm ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT id,
    mapContains(m_str, toFixedString('a', 2)),
    mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_str, toLowCardinality(CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))),
    mapContains(m_lc, toFixedString('a', 2)),
    mapContains(m_lc, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_fs, 'a'),
    mapContains(m_fs, 'a\0'),
    mapContains(m_lc_fs, 'a'),
    mapContains(m_enum, toFixedString('a', 2)),
    mapContains(m_enum, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))
FROM t_str_needles_buckets ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT id,
    mapContains(m_str, toFixedString('a', 2)),
    mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_str, toLowCardinality(CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))),
    mapContains(m_lc, toFixedString('a', 2)),
    mapContains(m_lc, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
    mapContains(m_fs, 'a'),
    mapContains(m_fs, 'a\0'),
    mapContains(m_lc_fs, 'a'),
    mapContains(m_enum, toFixedString('a', 2)),
    mapContains(m_enum, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))'))
FROM t_str_needles_buckets ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Filter / PREWHERE parity for `LowCardinality(String)` and `Nullable(FixedString)` needles.
SELECT id FROM t_str_needles_buckets WHERE mapContains(m_lc, toFixedString('a', 2)) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM t_str_needles_buckets WHERE mapContains(m_lc, toFixedString('a', 2)) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id FROM t_str_needles_norm WHERE mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM t_str_needles_norm WHERE mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Same-type needles (including Nullable/LowCardinality wrappers) still rewrite to `exists_<k>`.
SELECT
    countIf(explain LIKE '%m_str.exists_a%') > 0,
    countIf(explain LIKE '%m_lc.exists_a%') > 0,
    countIf(explain LIKE '%m_fs.exists_a%') > 0,
    countIf(explain LIKE '%m_enum.exists_a%') > 0
FROM (
    EXPLAIN actions = 1
    SELECT
        mapContains(m_str, CAST('a', 'Nullable(String)')),
        mapContains(m_lc, 'a'),
        mapContains(m_fs, toFixedString('a', 2)),
        mapContains(m_enum, 'a')
    FROM t_str_needles_norm
    SETTINGS optimize_functions_to_subcolumns = 1
);

-- Cross-type `FixedString` presence checks must NOT rewrite to `exists_<k>`.
SELECT countIf(explain LIKE '%exists_%')
FROM (
    EXPLAIN actions = 1
    SELECT
        mapContains(m_str, CAST(toFixedString('a', 2), 'Nullable(FixedString(2))')),
        mapContains(m_lc, toFixedString('a', 2)),
        mapContains(m_fs, 'a\0'),
        mapContains(m_enum, toFixedString('a', 2))
    FROM t_str_needles_buckets
    SETTINGS optimize_functions_to_subcolumns = 1
);

DROP TABLE t_str_needles_norm;
DROP TABLE t_str_needles_buckets;

SELECT '=== 10. Temporal Map key timezone changes across ALTER MODIFY COLUMN and wrapper tables ===';

DROP TABLE IF EXISTS t_tz_mv;
DROP TABLE IF EXISTS t_tz_merge;
DROP TABLE IF EXISTS t_tz_buf;
DROP TABLE IF EXISTS t_tz_buckets_wide;
DROP TABLE IF EXISTS t_tz_norm_compact_marks;
DROP TABLE IF EXISTS t_tz_norm_compact_nomarks;

CREATE TABLE t_tz_buckets_wide
(
    id UInt8,
    m Map(DateTime('UTC'), UInt8),
    m64 Map(DateTime64(3, 'UTC'), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0;

INSERT INTO t_tz_buckets_wide VALUES
    (1, map(toDateTime('2020-01-01 00:00:00', 'UTC'), 7), map(toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'), 17)),
    (2, map(toDateTime('2020-01-01 08:00:00', 'UTC'), 9), map(toDateTime64('2020-01-01 08:00:00.123', 3, 'UTC'), 19));

-- Wrapper tables (`Buffer`, `Merge`, `MaterializedView`) declaring a different key timezone must not
-- forward timezone-serialized `exists_<k>` / `key_<k>` subcolumns into a differently-zoned target.
CREATE TABLE t_tz_buf
(
    id UInt8,
    m Map(DateTime('Asia/Shanghai'), UInt8),
    m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
)
ENGINE = Buffer(currentDatabase(), t_tz_buckets_wide, 1, 10000, 10000, 1000000, 1000000, 10000000, 10000000);

CREATE TABLE t_tz_merge
(
    id UInt8,
    m Map(DateTime('Asia/Shanghai'), UInt8),
    m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
)
ENGINE = Merge(currentDatabase(), '^t_tz_buckets_wide$');

CREATE MATERIALIZED VIEW t_tz_mv
TO t_tz_buckets_wide
(
    id UInt8,
    m Map(DateTime('Asia/Shanghai'), UInt8),
    m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
)
AS SELECT toUInt8(0) AS id, CAST(map(), 'Map(DateTime(\'Asia/Shanghai\'), UInt8)') AS m, CAST(map(), 'Map(DateTime64(3, \'Asia/Shanghai\'), UInt8)') AS m64;

SELECT 'buf', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'buf', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'merge', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'merge', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'mv', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'mv', id, mapContains(m, toDateTime('2020-01-01 00:00:00', 'UTC')), mapContains(m64, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'))
FROM t_tz_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_tz_mv;
DROP TABLE t_tz_merge;
DROP TABLE t_tz_buf;

-- Timezone-only ALTER MODIFY COLUMN on Wide bucketed parts and Compact normalized parts (with & without marks).
SYSTEM STOP MERGES t_tz_buckets_wide;
ALTER TABLE t_tz_buckets_wide
    MODIFY COLUMN m Map(DateTime('Asia/Shanghai'), UInt8),
    MODIFY COLUMN m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 'wide_alter', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_buckets_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'wide_alter', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_buckets_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'wide_filter', id FROM t_tz_buckets_wide
WHERE mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai'))
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SYSTEM START MERGES t_tz_buckets_wide;
DROP TABLE t_tz_buckets_wide;

CREATE TABLE t_tz_norm_compact_marks
(
    id UInt8,
    m Map(DateTime('UTC'), UInt8),
    m64 Map(DateTime64(3, 'UTC'), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 100000000,
    write_marks_for_substreams_in_compact_parts = 1;

CREATE TABLE t_tz_norm_compact_nomarks
(
    id UInt8,
    m Map(DateTime('UTC'), UInt8),
    m64 Map(DateTime64(3, 'UTC'), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 100000000,
    write_marks_for_substreams_in_compact_parts = 0;

INSERT INTO t_tz_norm_compact_marks VALUES
    (1, map(toDateTime('2020-01-01 00:00:00', 'UTC'), 7), map(toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC'), 17)),
    (2, map(toDateTime('2020-01-01 08:00:00', 'UTC'), 9), map(toDateTime64('2020-01-01 08:00:00.123', 3, 'UTC'), 19));
INSERT INTO t_tz_norm_compact_nomarks SELECT * FROM t_tz_norm_compact_marks;

SYSTEM STOP MERGES t_tz_norm_compact_marks;
SYSTEM STOP MERGES t_tz_norm_compact_nomarks;
ALTER TABLE t_tz_norm_compact_marks
    MODIFY COLUMN m Map(DateTime('Asia/Shanghai'), UInt8),
    MODIFY COLUMN m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_tz_norm_compact_nomarks
    MODIFY COLUMN m Map(DateTime('Asia/Shanghai'), UInt8),
    MODIFY COLUMN m64 Map(DateTime64(3, 'Asia/Shanghai'), UInt8)
SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT 'compact_marks', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_norm_compact_marks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'compact_marks', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_norm_compact_marks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'compact_nomarks', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_norm_compact_nomarks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'compact_nomarks', id,
    mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')),
    m[toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')],
    mapContains(m64, toDateTime64('2020-01-01 08:00:00.123', 3, 'Asia/Shanghai'))
FROM t_tz_norm_compact_nomarks ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_tz_norm_compact_marks;
SYSTEM START MERGES t_tz_norm_compact_nomarks;
DROP TABLE t_tz_norm_compact_marks;
DROP TABLE t_tz_norm_compact_nomarks;
