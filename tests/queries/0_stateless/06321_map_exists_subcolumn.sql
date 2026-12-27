-- Tests for the `Map` `exists_<key>` dynamic subcolumn and rewriting `mapContains` / `mapContainsKey` /
-- `has` / `notHas` to `m.exists_<key>` (or `not(m.exists_<key>)`) on bucketed `Map` tables.

SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET optimize_rewrite_has_to_in = 0;
SET explain_query_plan_default = 'legacy';

SELECT '=== 1. Bucketed vs basic vs Memory vs wrapper engines ===';

DROP TABLE IF EXISTS t_exists_buffer;
DROP TABLE IF EXISTS t_exists_mv;
DROP TABLE IF EXISTS t_exists_merge;
DROP TABLE IF EXISTS t_exists_memory;
DROP TABLE IF EXISTS t_exists_basic;
DROP TABLE IF EXISTS t_exists_zero_bucketed;
DROP TABLE IF EXISTS t_exists_bucketed;

CREATE TABLE t_exists_bucketed (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 8,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

CREATE TABLE t_exists_zero_bucketed (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

CREATE TABLE t_exists_basic (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

CREATE TABLE t_exists_memory (id UInt64, m Map(String, String)) ENGINE = Memory;

INSERT INTO t_exists_bucketed VALUES
    (1, {'a': 'va', 'b': 'vb', '': 'vempty', 'x.y': 'vdot'}),
    (2, {'b': 'vb2', 'c': 'vc2'}),
    (3, {});
INSERT INTO t_exists_zero_bucketed SELECT * FROM t_exists_bucketed;
INSERT INTO t_exists_basic SELECT * FROM t_exists_bucketed;
INSERT INTO t_exists_memory SELECT * FROM t_exists_bucketed;

-- Bucketed MergeTree rewrites mapContains / mapContainsKey / has / notHas to m.exists_<k> (both everywhere & filter_only).
SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'a') FROM t_exists_bucketed);

SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT mapContainsKey(m, 'a') FROM t_exists_bucketed);

SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT has(m, 'a') FROM t_exists_bucketed);

SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT notHas(m, 'a') FROM t_exists_bucketed);

SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT m FROM t_exists_bucketed WHERE mapContains(m, 'a'));

SELECT
    countIf(explain LIKE '%m.exists_a%') > 0,
    countIf(explain LIKE '%m.keys%')
FROM (EXPLAIN actions = 1 SELECT m FROM t_exists_bucketed WHERE notHas(m, 'a'));

-- Zero-level bucketed MergeTree also rewrites to m.exists_<k>.
SELECT countIf(explain LIKE '%m.exists_a%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'a') FROM t_exists_zero_bucketed);

-- Basic MergeTree and Memory fall back to m.keys (never emit m.exists_<k> automatically).
SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'a') FROM t_exists_basic);
SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, 'a') FROM t_exists_memory);

-- Dynamic key on bucketed MergeTree falls back to m.keys.
SELECT countIf(explain LIKE '%m.exists_%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT mapContains(m, toString(id)) FROM t_exists_bucketed);

-- Wrapper engines (`Merge`, `MaterializedView`, `Buffer`) intentionally fall back to `m.keys` instead of
-- rewriting to `m.exists_<k>` because the target table may expose different key types, hidden physical
-- columns matching `m.exists_<k>`, or skip indexes on `m.keys`.
CREATE TABLE t_exists_merge (id UInt64, m Map(String, String)) ENGINE = Merge(currentDatabase(), '^t_exists_bucketed$');
CREATE MATERIALIZED VIEW t_exists_mv (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets'
AS SELECT id, m FROM t_exists_bucketed;
CREATE TABLE t_exists_buffer (id UInt64, m Map(String, String))
ENGINE = Buffer(currentDatabase(), t_exists_bucketed, 1, 10, 100, 10000, 1000000, 10000000, 100000000);

SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT id FROM t_exists_merge WHERE mapContains(m, 'a'));
SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT id FROM t_exists_mv WHERE mapContains(m, 'a'));
SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT id FROM t_exists_buffer WHERE mapContains(m, 'a'));

-- Mixed Merge (bucketed + basic) falls back to m.keys.
DROP TABLE t_exists_merge;
CREATE TABLE t_exists_merge (id UInt64, m Map(String, String)) ENGINE = Merge(currentDatabase(), '^t_exists_(bucketed|basic)$');
SELECT countIf(explain LIKE '%m.exists_a%'), countIf(explain LIKE '%m.keys%') > 0 FROM (EXPLAIN actions = 1 SELECT id FROM t_exists_merge WHERE mapContains(m, 'a'));

-- Explicit m.exists_<k> works on all storages, including empty key and dotted key.
SELECT id, m.exists_a, m.exists_b, m.exists_missing, m.exists_, m.`exists_x.y` FROM t_exists_bucketed ORDER BY id;
SELECT id, m.exists_a, m.exists_b, m.exists_missing, m.exists_, m.`exists_x.y` FROM t_exists_basic ORDER BY id;
SELECT id, m.exists_a, m.exists_b, m.exists_missing, m.exists_, m.`exists_x.y` FROM t_exists_memory ORDER BY id;

-- Function results match with optimize_functions_to_subcolumns = 1 vs 0 (incl. empty key, dotted key, filter_only).
SELECT id, mapContains(m, 'a'), mapContains(m, ''), mapContains(m, 'x.y'), has(m, 'b'), notHas(m, 'a') FROM t_exists_bucketed ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, mapContains(m, 'a'), mapContains(m, ''), mapContains(m, 'x.y'), has(m, 'b'), notHas(m, 'a') FROM t_exists_bucketed ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, m FROM t_exists_bucketed WHERE mapContains(m, 'a') ORDER BY id;
SELECT id, m FROM t_exists_bucketed WHERE notHas(m, 'a') ORDER BY id;

DROP TABLE t_exists_buffer;
DROP TABLE t_exists_mv;
DROP TABLE t_exists_merge;
DROP TABLE t_exists_memory;
DROP TABLE t_exists_basic;
DROP TABLE t_exists_zero_bucketed;
DROP TABLE t_exists_bucketed;

SELECT '=== 2. Nested containers, Compact/Wide/Sparse parts, and SubstreamsCache non-contiguous ranges ===';

DROP TABLE IF EXISTS t_exists_nested;
CREATE TABLE t_exists_nested
(
    id UInt64,
    am Array(Map(String, UInt64)),
    tm Tuple(m Map(String, UInt64)),
    ntm Nullable(Tuple(m Map(String, UInt64))),
    jm JSON(m Map(String, UInt64)),
    sm Map(String, UInt64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    ratio_of_defaults_for_sparse_serialization = 0.01,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_nested VALUES
    (1, [{'a': 1}, {'b': 2}], ({'a': 10}), ({'a': 20}), '{"m":{"a":30}}', {'a': 1}),
    (2, [], ({'b': 11}), NULL, '{"m":{"b":31}}', {}),
    (3, [{'a': 3, 'b': 4}], ({}), ({'b': 22}), '{"m":{}}', {});
-- Add many empty `sm` rows to trigger Sparse serialization on `sm`.
INSERT INTO t_exists_nested SELECT number + 10, [], tuple(map()), NULL, '{}', map() FROM numbers(200);

SELECT id, am.exists_a, tm.m.exists_a, ntm.m.exists_a, jm.m.exists_a, sm.exists_a
FROM t_exists_nested WHERE id <= 3 ORDER BY id;
SELECT sum(sm.exists_a), countIf(mapContains(sm, 'a')) FROM t_exists_nested;

-- Nullable(Tuple(m Map)) must NOT rewrite mapContains(ntm.m, 'a') to Nullable(UInt8) subcolumn (would yield NULL instead of 0).
SELECT id, mapContains(ntm.m, 'a') FROM t_exists_nested WHERE id <= 3 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, mapContains(ntm.m, 'a') FROM t_exists_nested WHERE id <= 3 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_exists_nested;

-- Compact part + non-contiguous Wide ranges mixing size0, exists_a, key_a (SubstreamsCache regression).
DROP TABLE IF EXISTS t_exists_cache;
CREATE TABLE t_exists_cache (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    index_granularity = 100,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_cache
SELECT number, if(number % 3 = 0, map('a', number, 'b', number + 1), map('b', number + 2))
FROM numbers(1000);

SELECT count(), sum(m.size0), sum(m.exists_a), sum(m.key_a), sum(m.exists_b)
FROM t_exists_cache
WHERE id < 200 OR id >= 600
SETTINGS max_threads = 1;

SELECT count(), sum(length(m)), countIf(mapContains(m, 'a')), sum(m['a']), countIf(mapContains(m, 'b'))
FROM t_exists_cache
WHERE id < 200 OR id >= 600
SETTINGS max_threads = 1, optimize_functions_to_subcolumns = 0;

DROP TABLE t_exists_cache;

-- Multi-bucket Compact part mixing full Map, size0, key_<k>, exists_<k>, and float-zero exists_0.
DROP TABLE IF EXISTS t_exists_compact;
CREATE TABLE t_exists_compact (id UInt64, m Map(String, UInt64), mf Map(Float64, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

INSERT INTO t_exists_compact VALUES
    (1, {'a': 1, 'b': 2}, map(toFloat64(-0.0), 10, toFloat64(1.5), 20)),
    (2, {'b': 3}, map(toFloat64(0.0), 30)),
    (3, {}, map());
SELECT id, m, m.size0, m.exists_a, m.key_a, mapContains(m, 'a'), notHas(m, 'a'), mf.exists_0, mapContains(mf, 0.0)
FROM t_exists_compact ORDER BY id;
DROP TABLE t_exists_compact;

SELECT '=== 3. Non-String key types, coercions, NaN/NULL, LowCardinality, and masked secrets ===';

DROP TABLE IF EXISTS t_exists_types;
CREATE TABLE t_exists_types
(
    id UInt64,
    mi Map(Int64, String),
    mu Map(UInt64, String),
    mi8 Map(Int8, String),
    mf Map(Float64, String),
    muuid Map(UUID, String),
    mfs Map(FixedString(4), String),
    mlc Map(LowCardinality(String), String),
    me Map(Enum8('a' = 1, 'b' = 2, 'c' = 3), String),
    mb Map(Bool, String),
    mdt Map(DateTime('UTC'), String),
    mt Map(Tuple(Int64, String), String),
    md Map(Dynamic, String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 8,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_types VALUES
(
    1,
    map(toInt64(-5), 'neg', toInt64(20), 'pos'),
    map(toUInt64(7), 'seven'),
    map(toInt8(-2), 'm2', toInt8(10), 'p10'),
    map(toFloat64(-0.0), 'nz', toFloat64(1.5), 'f', nan, 'nan_v'),
    map(toUUID('00000000-0000-0000-0000-000000000001'), 'u1'),
    map(toFixedString('abcd', 4), 'fs1', toFixedString('ab', 4), 'fs2'),
    map(CAST('k1', 'LowCardinality(String)'), 'lc1', CAST('k1\0', 'LowCardinality(String)'), 'lc2'),
    map(CAST('a', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), 'ea'),
    map(true, 'bt'),
    map(toDateTime('2025-01-01 00:00:00', 'UTC'), 'dt1'),
    map((toInt64(1), 'x'), 't1'),
    map(CAST('dk', 'Dynamic'), 'dv')
),
(
    2,
    map(), map(), map(), map(toFloat64(0.0), 'pz'), map(), map(), map(), map(), map(), map(), map(), map()
);

-- Verify rewrites fire for exact/safe non-String keys.
SELECT
    countIf(explain LIKE '%mi.exists_-5%') > 0,
    countIf(explain LIKE '%mu.exists_7%') > 0,
    countIf(explain LIKE '%mf.exists_0%') > 0,
    countIf(explain LIKE '%mf.exists_1.5%') > 0,
    countIf(explain LIKE '%muuid.exists_00000000-0000-0000-0000-000000000001%') > 0,
    countIf(explain LIKE '%mfs.exists_abcd%') > 0,
    countIf(explain LIKE '%mlc.exists_k1%') > 0,
    countIf(explain LIKE '%me.exists_a%') > 0,
    countIf(explain LIKE '%mdt.exists_2025-01-01 00:00:00%') > 0,
    countIf(explain LIKE '%mt.exists_(1,\'x\')%') > 0
FROM (
    EXPLAIN actions = 1
    SELECT
        mapContains(mi, -5), mapContains(mu, 7),
        mapContains(mf, 0.0), mapContains(mf, 1.5),
        mapContains(muuid, toUUID('00000000-0000-0000-0000-000000000001')),
        mapContains(mfs, toFixedString('abcd', 4)),
        has(mlc, 'k1'),
        mapContains(me, 'a'),
        mapContains(mdt, toDateTime('2025-01-01 00:00:00', 'UTC')),
        mapContains(mt, (toInt64(1), 'x'))
    FROM t_exists_types
);

-- Unsafe coercions (out-of-range int, NaN, mixed-width FixedString, numeric-string Enum, Bool 2, Dynamic key) must NOT rewrite to exists_*.
SELECT countIf(explain LIKE '%.exists_%')
FROM (
    EXPLAIN actions = 1
    SELECT
        mapContains(mu, -1),
        mapContains(mi8, 1000),
        mapContains(mf, nan),
        mapContains(mfs, 'ab'),
        has(mlc, toFixedString('k1', 3)),
        mapContains(me, '1'),
        mapContains(mb, 2),
        mapContains(md, 'dk')
    FROM t_exists_types
);

-- Masked secret constants must NOT leak into EXPLAIN as exists_<secret>.
DROP TABLE IF EXISTS t_exists_secret;
CREATE TABLE t_exists_secret (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_exists_secret VALUES (1, {'SUPER_SECRET': '0123456789abcdef'});
SELECT count()
FROM (EXPLAIN QUERY TREE SELECT encrypt('aes-128-ecb', 'data', if(mapContains(m, 'SUPER_SECRET'), '0123456789abcdef', 'fedcba9876543210')) FROM t_exists_secret)
WHERE explain LIKE '%SUPER_SECRET%';
SELECT count()
FROM (EXPLAIN QUERY TREE SELECT mapContains(m, 'SUPER_SECRET') FROM t_exists_secret)
WHERE explain LIKE '%exists_SUPER_SECRET%';
DROP TABLE t_exists_secret;

-- Exact parity between optimize_functions_to_subcolumns = 1 and 0 across all types (incl. -0.0/0.0/nan/LowCardinality).
SELECT
    id,
    mapContains(mi, -5), mapContains(mi, 99),
    mapContains(mu, 7), mapContains(mu, -1),
    mapContains(mi8, 10), mapContains(mi8, 1000),
    mapContains(mf, 0.0), mapContains(mf, -0.0), mapContains(mf, 1.5), mapContains(mf, nan), notHas(mf, nan),
    mapContains(muuid, toUUID('00000000-0000-0000-0000-000000000001')),
    mapContains(mfs, toFixedString('abcd', 4)), mapContains(mfs, 'ab'),
    has(mlc, 'k1'), notHas(mlc, 'k1'), has(mlc, toFixedString('k1', 3)),
    mapContains(me, 'a'), mapContains(me, 'c'), mapContains(me, '1'),
    mapContains(mb, true), mapContains(mb, false), mapContains(mb, 1), mapContains(mb, 2),
    mapContains(mdt, toDateTime('2025-01-01 00:00:00', 'UTC')),
    mapContains(mt, (toInt64(1), 'x')),
    mapContains(md, 'dk')
FROM t_exists_types ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    id,
    mapContains(mi, -5), mapContains(mi, 99),
    mapContains(mu, 7), mapContains(mu, -1),
    mapContains(mi8, 10), mapContains(mi8, 1000),
    mapContains(mf, 0.0), mapContains(mf, -0.0), mapContains(mf, 1.5), mapContains(mf, nan), notHas(mf, nan),
    mapContains(muuid, toUUID('00000000-0000-0000-0000-000000000001')),
    mapContains(mfs, toFixedString('abcd', 4)), mapContains(mfs, 'ab'),
    has(mlc, 'k1'), notHas(mlc, 'k1'), has(mlc, toFixedString('k1', 3)),
    mapContains(me, 'a'), mapContains(me, 'c'), mapContains(me, '1'),
    mapContains(mb, true), mapContains(mb, false), mapContains(mb, 1), mapContains(mb, 2),
    mapContains(mdt, toDateTime('2025-01-01 00:00:00', 'UTC')),
    mapContains(mt, (toInt64(1), 'x')),
    mapContains(md, 'dk')
FROM t_exists_types ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_exists_types;

SELECT '=== 4. Shadowing protection and ALTER TABLE dotted-column check ===';

DROP TABLE IF EXISTS t_exists_shadow;
CREATE TABLE t_exists_shadow (id UInt64, m Map(String, UInt64), `m.exists_a` UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_exists_shadow VALUES (1, {'b': 1}, 1), (2, {'a': 2}, 0);

-- Real column `m.exists_a` must not be read by `mapContains(m, 'a')`.
SELECT id, `m.exists_a`, mapContains(m, 'a') FROM t_exists_shadow ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, `m.exists_a`, mapContains(m, 'a') FROM t_exists_shadow ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_exists_shadow;

-- ALTER TABLE must reject newly adding a physical column that shadows `m.exists_a` on `m Map(String, UInt64)`.
DROP TABLE IF EXISTS t_exists_alter_shadow;
CREATE TABLE t_exists_alter_shadow (id UInt64, m Map(String, UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_exists_alter_shadow VALUES (1, {'a': 1});
ALTER TABLE t_exists_alter_shadow ADD COLUMN `m.exists_a` UInt8; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t_exists_alter_shadow;

SELECT '=== 5. PREWHERE cost ordering and single-bucket keys-only I/O reduction ===';

DROP TABLE IF EXISTS t_exists_io;
CREATE TABLE t_exists_io (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 16,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    index_granularity = 1024,
    index_granularity_bytes = 10485760;

INSERT INTO t_exists_io
SELECT
    number,
    mapFromArrays(
        arrayMap(i -> concat('k_', toString(i)), range(16)),
        arrayMap(i -> concat(hex(sipHash128(number, i)), hex(sipHash128(number + 100000, i))), range(16))
    )
FROM numbers(10000)
SETTINGS min_compress_block_size = 65536, max_compress_block_size = 65536;
OPTIMIZE TABLE t_exists_io FINAL SETTINGS min_compress_block_size = 65536, max_compress_block_size = 65536;

-- PREWHERE reorders keys-only `m.exists_k_0` before value-reading `m.key_k_1` when values are wide.
SELECT position(explain, 'm.exists_k_0') > 0 AND position(explain, 'm.exists_k_0') < position(explain, 'm.key_k_1')
FROM (
    EXPLAIN actions = 1
    SELECT count() FROM t_exists_io WHERE m['k_1'] = 'nope' AND mapContains(m, 'k_0')
    SETTINGS
        query_plan_optimize_prewhere = 1,
        optimize_move_to_prewhere = 1,
        allow_reorder_prewhere_conditions = 1,
        allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1,
        use_statistics = 0,
        enable_parallel_replicas = 0
)
WHERE explain LIKE '%Prewhere filter column%';

-- Verify `mapContains(m, 'k_0')` (`m.exists_k_0`) reads far fewer compressed bytes than both full-Map and `m.keys`.
SELECT count() FROM t_exists_io WHERE mapContains(m, 'k_0')
SETTINGS optimize_functions_to_subcolumns = 1, use_uncompressed_cache = 0, use_query_condition_cache = 0, enable_filesystem_cache = 0, use_columns_cache = 0, enable_reads_from_columns_cache = 0, enable_parallel_replicas = 0, log_comment = '06321_exists_subcol';
SELECT count() FROM t_exists_io WHERE has(m.keys, 'k_0')
SETTINGS optimize_functions_to_subcolumns = 1, use_uncompressed_cache = 0, use_query_condition_cache = 0, enable_filesystem_cache = 0, use_columns_cache = 0, enable_reads_from_columns_cache = 0, enable_parallel_replicas = 0, log_comment = '06321_all_keys_subcol';
SELECT count() FROM t_exists_io WHERE mapContains(m, 'k_0')
SETTINGS optimize_functions_to_subcolumns = 0, use_uncompressed_cache = 0, use_query_condition_cache = 0, enable_filesystem_cache = 0, use_columns_cache = 0, enable_reads_from_columns_cache = 0, enable_parallel_replicas = 0, log_comment = '06321_full_map';
SYSTEM FLUSH LOGS query_log;

SELECT
    (SELECT ProfileEvents['ReadCompressedBytes'] FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06321_exists_subcol'
     ORDER BY event_time_microseconds DESC LIMIT 1)
    <
    (SELECT ProfileEvents['ReadCompressedBytes'] FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06321_all_keys_subcol'
     ORDER BY event_time_microseconds DESC LIMIT 1),
    (SELECT ProfileEvents['ReadCompressedBytes'] FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06321_exists_subcol'
     ORDER BY event_time_microseconds DESC LIMIT 1) * 10
    <
    (SELECT ProfileEvents['ReadCompressedBytes'] FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query AND log_comment = '06321_full_map'
     ORDER BY event_time_microseconds DESC LIMIT 1);

DROP TABLE t_exists_io;

SELECT '=== 6. Variant keys (top-level & nested in Tuple) preserve active alternative ===';

DROP TABLE IF EXISTS t_exists_variant;
CREATE TABLE t_exists_variant
(
    id UInt64,
    mv Map(Variant(Bool, UInt64), String),
    mtv Map(Tuple(Variant(Bool, UInt64), Int64), String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_variant
SELECT 1, map(CAST(toUInt64(1), 'Variant(Bool, UInt64)'), 'number'), map((CAST(toUInt64(1), 'Variant(Bool, UInt64)'), toInt64(7)), 't_number');
INSERT INTO t_exists_variant
SELECT 2, map(CAST(true, 'Variant(Bool, UInt64)'), 'boolean'), map((CAST(true, 'Variant(Bool, UInt64)'), toInt64(7)), 't_boolean');

SELECT countIf(explain LIKE '%.exists_%')
FROM (
    EXPLAIN actions = 1
    SELECT
        mapContains(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
        has(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
        notHas(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
        mapContains(mtv, (CAST(toUInt64(1), 'Variant(Bool, UInt64)'), toInt64(7)))
    FROM t_exists_variant
);

SELECT
    id,
    mapContains(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    has(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    notHas(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    mapContains(mv, CAST(true, 'Variant(Bool, UInt64)')),
    mapContains(mtv, (CAST(toUInt64(1), 'Variant(Bool, UInt64)'), toInt64(7))),
    mapContains(mtv, (CAST(true, 'Variant(Bool, UInt64)'), toInt64(7)))
FROM t_exists_variant ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    id,
    mapContains(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    has(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    notHas(mv, CAST(toUInt64(1), 'Variant(Bool, UInt64)')),
    mapContains(mv, CAST(true, 'Variant(Bool, UInt64)')),
    mapContains(mtv, (CAST(toUInt64(1), 'Variant(Bool, UInt64)'), toInt64(7))),
    mapContains(mtv, (CAST(true, 'Variant(Bool, UInt64)'), toInt64(7)))
FROM t_exists_variant ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_exists_variant;

SELECT '=== 7. Skip index declared directly on m.keys is preserved ===';

DROP TABLE IF EXISTS t_exists_indexed_keys;
CREATE TABLE t_exists_indexed_keys
(
    id UInt64,
    m Map(String, UInt64),
    INDEX keys_idx m.keys TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    index_granularity = 512,
    index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_indexed_keys
SELECT number, map(if(number = 1, 'needle', 'other'), number) FROM numbers(65536);
OPTIMIZE TABLE t_exists_indexed_keys FINAL;

SELECT count() FROM t_exists_indexed_keys WHERE mapContains(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

SELECT count() FROM t_exists_indexed_keys WHERE has(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

SELECT id, m FROM t_exists_indexed_keys WHERE mapContains(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

SELECT countIf(explain LIKE '%Name: keys_idx%' OR explain LIKE '%Granules: 1/128%') >= 2
FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM t_exists_indexed_keys WHERE mapContains(m, 'needle')
    SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0
);

-- Wrapper engines (`Merge`, `Buffer`) over a bucketed table with an index on `m.keys` preserve child index use.
DROP TABLE IF EXISTS t_exists_indexed_merge;
DROP TABLE IF EXISTS t_exists_indexed_buffer;
CREATE TABLE t_exists_indexed_merge (id UInt64, m Map(String, UInt64))
ENGINE = Merge(currentDatabase(), '^t_exists_indexed_keys$');
CREATE TABLE t_exists_indexed_buffer (id UInt64, m Map(String, UInt64))
ENGINE = Buffer(currentDatabase(), t_exists_indexed_keys, 1, 10, 100, 10000, 1000000, 10000000, 100000000);

SELECT count() FROM t_exists_indexed_merge WHERE mapContains(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

SELECT count() FROM t_exists_indexed_merge WHERE has(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

SELECT countIf(explain LIKE '%Name: keys_idx%' OR explain LIKE '%Granules: 1/128%') >= 2
FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM t_exists_indexed_merge WHERE mapContains(m, 'needle')
    SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, enable_parallel_replicas = 0
);

SELECT count() FROM t_exists_indexed_buffer WHERE mapContains(m, 'needle')
SETTINGS optimize_functions_to_subcolumns = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'keys_idx';

DROP TABLE t_exists_indexed_buffer;
DROP TABLE t_exists_indexed_merge;
DROP TABLE t_exists_indexed_keys;

SELECT '=== 8. Wrapper storages (Merge, Buffer, MaterializedView) keep child column isolation and key conversions ===';

-- Underlying child has a hidden physical column `m.exists_a` not exposed by `Merge`, `Buffer`, or `MaterializedView`.
DROP TABLE IF EXISTS t_exists_wrap_shadow_src;
DROP TABLE IF EXISTS t_exists_wrap_shadow_merge;
DROP TABLE IF EXISTS t_exists_wrap_shadow_buffer;
DROP TABLE IF EXISTS t_exists_wrap_shadow_mv;
DROP TABLE IF EXISTS t_exists_wrap_shadow_in;

CREATE TABLE t_exists_wrap_shadow_src
(
    id UInt64,
    m Map(String, String),
    `m.exists_a` UInt8
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_exists_wrap_shadow_src VALUES (1, {'a': 'present'}, 0), (2, {}, 1);

CREATE TABLE t_exists_wrap_shadow_merge (id UInt64, m Map(String, String))
ENGINE = Merge(currentDatabase(), '^t_exists_wrap_shadow_src$');
CREATE TABLE t_exists_wrap_shadow_buffer (id UInt64, m Map(String, String))
ENGINE = Buffer(currentDatabase(), t_exists_wrap_shadow_src, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
CREATE TABLE t_exists_wrap_shadow_in (id UInt64, m Map(String, String)) ENGINE = Null;
CREATE MATERIALIZED VIEW t_exists_wrap_shadow_mv TO t_exists_wrap_shadow_src (id UInt64, m Map(String, String))
AS SELECT id, m FROM t_exists_wrap_shadow_in;

SELECT id, mapContains(m, 'a') FROM t_exists_wrap_shadow_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, mapContains(m, 'a') FROM t_exists_wrap_shadow_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, mapContains(m, 'a') FROM t_exists_wrap_shadow_buffer ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, mapContains(m, 'a') FROM t_exists_wrap_shadow_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE t_exists_wrap_shadow_mv;
DROP TABLE t_exists_wrap_shadow_in;
DROP TABLE t_exists_wrap_shadow_buffer;
DROP TABLE t_exists_wrap_shadow_merge;
DROP TABLE t_exists_wrap_shadow_src;

-- `Merge` converting child `Map(Float64, String)` keys to `Map(Int64, String)` preserves key conversion before presence check.
DROP TABLE IF EXISTS t_exists_wrap_cast_src;
DROP TABLE IF EXISTS t_exists_wrap_cast_merge;
CREATE TABLE t_exists_wrap_cast_src (id UInt64, m Map(Float64, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_exists_wrap_cast_src VALUES (1, {1.5: 'fractional'}), (2, {1.0: 'integer'});
CREATE TABLE t_exists_wrap_cast_merge (id UInt64, m Map(Int64, String))
ENGINE = Merge(currentDatabase(), '^t_exists_wrap_cast_src$');

SELECT id, mapContains(m, toInt64(1)) FROM t_exists_wrap_cast_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, mapContains(m, toInt64(1)) FROM t_exists_wrap_cast_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

DROP TABLE t_exists_wrap_cast_merge;
DROP TABLE t_exists_wrap_cast_src;

SELECT '=== 9. Pending ALTER MODIFY COLUMN key-type change converts parent before exists_ extraction ===';

-- Wide part with pending `Float64 -> Int64` key-type change (both SELECT and PREWHERE paths).
DROP TABLE IF EXISTS t_exists_alter_wide;
CREATE TABLE t_exists_alter_wide (id UInt64, m Map(Float64, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_alter_wide VALUES (1, {1.5: 'fractional'}), (2, {2.5: 'other'});
SYSTEM STOP MERGES t_exists_alter_wide;
ALTER TABLE t_exists_alter_wide MODIFY COLUMN m Map(Int64, String) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT id, mapContains(m, toInt64(1)) FROM t_exists_alter_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, mapContains(m, toInt64(1)) FROM t_exists_alter_wide ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM t_exists_alter_wide WHERE mapContains(m, toInt64(1)) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
SYSTEM START MERGES t_exists_alter_wide;
DROP TABLE t_exists_alter_wide;

-- Compact part with pending `Float64 -> Int64` key-type change.
DROP TABLE IF EXISTS t_exists_alter_compact;
CREATE TABLE t_exists_alter_compact (id UInt64, m Map(Float64, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 100000000,
    min_rows_for_wide_part = 100000000;

INSERT INTO t_exists_alter_compact VALUES (1, {1.5: 'fractional'}), (2, {2.5: 'other'});
SYSTEM STOP MERGES t_exists_alter_compact;
ALTER TABLE t_exists_alter_compact MODIFY COLUMN m Map(Int64, String) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT id, mapContains(m, toInt64(1)) FROM t_exists_alter_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, mapContains(m, toInt64(1)) FROM t_exists_alter_compact ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM t_exists_alter_compact WHERE mapContains(m, toInt64(1)) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1;
SYSTEM START MERGES t_exists_alter_compact;
DROP TABLE t_exists_alter_compact;

-- Older `basic` Wide part with `Map(UInt64, String)` where the new key (`''` for `Map(String, String)`)
-- does not parse as the part's old key type must still defer to converted parent rather than reading old `.keys.bin`.
DROP TABLE IF EXISTS t_exists_alter_basic_to_str;
CREATE TABLE t_exists_alter_basic_to_str (m Map(UInt64, String))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

INSERT INTO t_exists_alter_basic_to_str VALUES (map(toUInt64(0), 'value'));
SYSTEM STOP MERGES t_exists_alter_basic_to_str;
ALTER TABLE t_exists_alter_basic_to_str MODIFY SETTING
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';
ALTER TABLE t_exists_alter_basic_to_str MODIFY COLUMN m Map(String, String) SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT mapContains(m, '') FROM t_exists_alter_basic_to_str SETTINGS optimize_functions_to_subcolumns = 0;
SELECT mapContains(m, '') FROM t_exists_alter_basic_to_str SETTINGS optimize_functions_to_subcolumns = 1;
SELECT m, m.exists_, has(mapKeys(m), '') FROM t_exists_alter_basic_to_str SETTINGS optimize_functions_to_subcolumns = 0;
SYSTEM START MERGES t_exists_alter_basic_to_str;
DROP TABLE t_exists_alter_basic_to_str;

SELECT '=== 10. Narrow SELECT grants (ALIAS-only and m.keys-only) do not fail with ACCESS_DENIED ===';

DROP TABLE IF EXISTS t_exists_alias_grant;
CREATE TABLE t_exists_alias_grant
(
    m Map(LowCardinality(String), String),
    m_plain Map(String, String),
    a Map(LowCardinality(String), String) ALIAS m
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_exists_alias_grant (m, m_plain) VALUES ({'a': 'value'}, {'a': 'value'});

DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT(a), SELECT(`m_plain.keys`) ON t_exists_alias_grant TO {CLICKHOUSE_DATABASE:Identifier};

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT has(a, 'a'), notHas(a, 'a') FROM t_exists_alias_grant SETTINGS optimize_functions_to_subcolumns = 0, optimize_rewrite_has_to_in = 0, enable_parallel_replicas = 0;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT has(a, 'a'), notHas(a, 'a') FROM t_exists_alias_grant SETTINGS optimize_functions_to_subcolumns = 1, optimize_rewrite_has_to_in = 0, enable_parallel_replicas = 0;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} SELECT mapContains(m_plain, 'a'), mapContainsKey(m_plain, 'a'), has(m_plain, 'a'), notHas(m_plain, 'a') FROM t_exists_alias_grant SETTINGS optimize_functions_to_subcolumns = 1, optimize_rewrite_has_to_in = 0, enable_parallel_replicas = 0;

DROP USER {CLICKHOUSE_DATABASE:Identifier};
DROP TABLE t_exists_alias_grant;
