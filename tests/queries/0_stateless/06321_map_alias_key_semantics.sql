SET enable_parallel_replicas = 0;
SET allow_suspicious_low_cardinality_types = 1;

-- 1. Tuple(Nullable(Int8)) with NULL in direct map and conditional alias
DROP TABLE IF EXISTS map_alias_nullable_tuple_keys;
CREATE TABLE map_alias_nullable_tuple_keys
(
    flag UInt8,
    key Tuple(Nullable(Int8)),
    value String,
    raw Map(Tuple(Nullable(Int8)), String),
    attrs ALIAS map(key, value),
    cond_attrs ALIAS if(flag, map(key, value), raw)
) ENGINE = Memory;
INSERT INTO map_alias_nullable_tuple_keys VALUES (1, tuple(NULL), 'present', map());

SELECT 'nullable_tuple_0', has(attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       has(cond_attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(cond_attrs, tuple(CAST(NULL, 'Nullable(Int8)')))
FROM map_alias_nullable_tuple_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT 'nullable_tuple_1', has(attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       has(cond_attrs, tuple(CAST(NULL, 'Nullable(Int8)'))),
       mapContainsKey(cond_attrs, tuple(CAST(NULL, 'Nullable(Int8)')))
FROM map_alias_nullable_tuple_keys SETTINGS optimize_map_alias_pushdown = 1;
DROP TABLE map_alias_nullable_tuple_keys;

-- 2. Tuple(Float64) with NaN in direct map, conditional alias, and mapFilter payload check
DROP TABLE IF EXISTS map_alias_nan_tuple_keys;
CREATE TABLE map_alias_nan_tuple_keys
(
    flag UInt8,
    key Tuple(Float64),
    value String,
    raw Map(Tuple(Float64), String),
    attrs ALIAS map(key, value),
    cond_attrs ALIAS if(flag, map(key, value), raw),
    filtered ALIAS mapFilter((k, v) -> reinterpretAsUInt64(k.1) != reinterpretAsUInt64(toFloat64('nan')), raw)
) ENGINE = Memory;
INSERT INTO map_alias_nan_tuple_keys VALUES
    (1, tuple(toFloat64('nan')), 'present', map(tuple(reinterpretAsFloat64(bitOr(reinterpretAsUInt64(toFloat64('nan')), toUInt64(1)))), 'payload'));

SELECT 'nan_tuple_0', has(attrs, tuple(toFloat64('nan'))),
       mapContainsKey(attrs, tuple(toFloat64('nan'))),
       has(cond_attrs, tuple(toFloat64('nan'))),
       mapContainsKey(cond_attrs, tuple(toFloat64('nan'))),
       has(filtered, tuple(toFloat64('nan'))),
       mapContainsKey(filtered, tuple(toFloat64('nan')))
FROM map_alias_nan_tuple_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT 'nan_tuple_1', has(attrs, tuple(toFloat64('nan'))),
       mapContainsKey(attrs, tuple(toFloat64('nan'))),
       has(cond_attrs, tuple(toFloat64('nan'))),
       mapContainsKey(cond_attrs, tuple(toFloat64('nan'))),
       has(filtered, tuple(toFloat64('nan'))),
       mapContainsKey(filtered, tuple(toFloat64('nan')))
FROM map_alias_nan_tuple_keys SETTINGS optimize_map_alias_pushdown = 1;
DROP TABLE map_alias_nan_tuple_keys;

-- 3. BFloat16 and LowCardinality(Float64) with NaN
DROP TABLE IF EXISTS map_alias_float_nan_keys;
CREATE TABLE map_alias_float_nan_keys
(
    bf BFloat16,
    lcf LowCardinality(Float64),
    v String,
    m_bf ALIAS map(bf, v),
    m_lcf ALIAS map(lcf, v)
) ENGINE = Memory;
INSERT INTO map_alias_float_nan_keys VALUES (toBFloat16('nan'), CAST(nan, 'LowCardinality(Float64)'), 'a');

SELECT 'bf_lcf_0',
       has(m_bf, toBFloat16('nan')), mapContainsKey(m_bf, toBFloat16('nan')),
       has(m_lcf, CAST(nan, 'LowCardinality(Float64)')), mapContainsKey(m_lcf, CAST(nan, 'LowCardinality(Float64)'))
FROM map_alias_float_nan_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT 'bf_lcf_1',
       has(m_bf, toBFloat16('nan')), mapContainsKey(m_bf, toBFloat16('nan')),
       has(m_lcf, CAST(nan, 'LowCardinality(Float64)')), mapContainsKey(m_lcf, CAST(nan, 'LowCardinality(Float64)'))
FROM map_alias_float_nan_keys SETTINGS optimize_map_alias_pushdown = 1;
DROP TABLE map_alias_float_nan_keys;

-- 4. Variant and Dynamic keys
DROP TABLE IF EXISTS map_alias_dynamic_keys;
CREATE TABLE map_alias_dynamic_keys
(
    v_num Variant(Int64, Float64),
    tv Tuple(Variant(Int8, String)),
    d_num Dynamic,
    d_nan Dynamic,
    m_v ALIAS map(v_num, 'a'),
    m_tv ALIAS map(tv, 'a'),
    m_dn ALIAS map(d_num, 'a'),
    m_dnan ALIAS map(d_nan, 'a')
) ENGINE = Memory;
INSERT INTO map_alias_dynamic_keys VALUES (toInt64(1), tuple(NULL), toInt64(1), toFloat64('nan'));

SELECT 'dyn_0',
       has(m_v, CAST(toFloat64(1), 'Variant(Int64, Float64)')),
       mapContainsKey(m_v, CAST(toFloat64(1), 'Variant(Int64, Float64)')),
       has(m_tv, tuple(CAST(NULL, 'Variant(Int8, String)'))),
       mapContainsKey(m_tv, tuple(CAST(NULL, 'Variant(Int8, String)'))),
       has(m_dn, CAST(toUInt64(1), 'Dynamic')),
       mapContainsKey(m_dn, CAST(toUInt64(1), 'Dynamic')),
       has(m_dnan, CAST(toFloat64('nan'), 'Dynamic')),
       mapContainsKey(m_dnan, CAST(toFloat64('nan'), 'Dynamic'))
FROM map_alias_dynamic_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT 'dyn_1',
       has(m_v, CAST(toFloat64(1), 'Variant(Int64, Float64)')),
       mapContainsKey(m_v, CAST(toFloat64(1), 'Variant(Int64, Float64)')),
       has(m_tv, tuple(CAST(NULL, 'Variant(Int8, String)'))),
       mapContainsKey(m_tv, tuple(CAST(NULL, 'Variant(Int8, String)'))),
       has(m_dn, CAST(toUInt64(1), 'Dynamic')),
       mapContainsKey(m_dn, CAST(toUInt64(1), 'Dynamic')),
       has(m_dnan, CAST(toFloat64('nan'), 'Dynamic')),
       mapContainsKey(m_dnan, CAST(toFloat64('nan'), 'Dynamic'))
FROM map_alias_dynamic_keys SETTINGS optimize_map_alias_pushdown = 1;
DROP TABLE map_alias_dynamic_keys;

-- 5. Exact type identity (Bool vs UInt8, DateTime time zones)
DROP TABLE IF EXISTS map_alias_exact_type_keys;
CREATE TABLE map_alias_exact_type_keys
(
    raw_bool Map(Bool, String),
    raw_dt Map(DateTime('UTC'), String),
    f_bool ALIAS mapFilter((k, v) -> toString(k) = 'true', raw_bool),
    f_dt ALIAS mapFilter((k, v) -> toHour(k) = 0, raw_dt)
) ENGINE = Memory;
INSERT INTO map_alias_exact_type_keys VALUES (map(true, 'yes'), map(toDateTime('2024-01-01 00:00:00', 'UTC'), 'midnight_utc'));

SELECT 'exact_0',
       has(f_bool, toUInt8(1)), mapContainsKey(f_bool, toUInt8(1)),
       has(f_bool, true), mapContainsKey(f_bool, true),
       f_dt[toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo')], has(f_dt, toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo')),
       f_dt[toDateTime('2024-01-01 00:00:00', 'UTC')], has(f_dt, toDateTime('2024-01-01 00:00:00', 'UTC'))
FROM map_alias_exact_type_keys SETTINGS optimize_map_alias_pushdown = 0;
SELECT 'exact_1',
       has(f_bool, toUInt8(1)), mapContainsKey(f_bool, toUInt8(1)),
       has(f_bool, true), mapContainsKey(f_bool, true),
       f_dt[toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo')], has(f_dt, toDateTime('2024-01-01 09:00:00', 'Asia/Tokyo')),
       f_dt[toDateTime('2024-01-01 00:00:00', 'UTC')], has(f_dt, toDateTime('2024-01-01 00:00:00', 'UTC'))
FROM map_alias_exact_type_keys SETTINGS optimize_map_alias_pushdown = 1;
DROP TABLE map_alias_exact_type_keys;

-- 6. Unsupported arrayElement and mapUpdate key types must still throw
DROP TABLE IF EXISTS map_alias_unsupported_ops;
CREATE TABLE map_alias_unsupported_ops
(
    k Tuple(Int8),
    raw Map(Tuple(Int8), String),
    mk ALIAS map(k, 'v'),
    u ALIAS mapUpdate(raw, map(k, 'new'))
) ENGINE = Memory;
INSERT INTO map_alias_unsupported_ops VALUES (tuple(1), map(tuple(1), 'old'));

SELECT mk[tuple(toInt8(1))] FROM map_alias_unsupported_ops SETTINGS optimize_map_alias_pushdown = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT has(u, tuple(toInt8(1))) FROM map_alias_unsupported_ops SETTINGS optimize_map_alias_pushdown = 1; -- { serverError NOT_IMPLEMENTED }
DROP TABLE map_alias_unsupported_ops;

-- 7. Whitelisted scalar keys still push down and skip reads
DROP TABLE IF EXISTS map_alias_scalar_skip_read;
CREATE TABLE map_alias_scalar_skip_read
(
    id UInt32,
    raw_i32 Map(Int32, String),
    raw_bool Map(Bool, String),
    raw_dt Map(DateTime('UTC'), String),
    raw_uuid Map(UUID, String),
    raw_lc Map(LowCardinality(String), String),
    f_i32 ALIAS mapFilter((k, v) -> k != toInt32(42), raw_i32),
    f_bool ALIAS mapFilter((k, v) -> k != true, raw_bool),
    f_dt ALIAS mapFilter((k, v) -> k != toDateTime('2024-01-01 00:00:00', 'UTC'), raw_dt),
    f_uuid ALIAS mapFilter((k, v) -> k != toUUID('00000000-0000-0000-0000-000000000001'), raw_uuid),
    f_lc ALIAS mapFilter((k, v) -> k != 'hidden', raw_lc)
) ENGINE = MergeTree ORDER BY id;
INSERT INTO map_alias_scalar_skip_read
SELECT number,
       map(toInt32(42), 'x'),
       map(true, 'x'),
       map(toDateTime('2024-01-01 00:00:00', 'UTC'), 'x'),
       map(toUUID('00000000-0000-0000-0000-000000000001'), 'x'),
       map('hidden', 'x')
FROM numbers(100);

SELECT 'skip_read',
       count()
FROM map_alias_scalar_skip_read
WHERE has(f_i32, toInt32(42))
   OR has(f_bool, true)
   OR has(f_dt, toDateTime('2024-01-01 00:00:00', 'UTC'))
   OR has(f_uuid, toUUID('00000000-0000-0000-0000-000000000001'))
   OR has(f_lc, 'hidden')
SETTINGS optimize_map_alias_pushdown = 1, max_rows_to_read = 1;
DROP TABLE map_alias_scalar_skip_read;
