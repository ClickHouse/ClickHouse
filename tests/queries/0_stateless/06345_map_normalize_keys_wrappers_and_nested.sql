SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

SELECT '=== 1. Variant Map key rewrite safety & explicit cross-type wrapper exists_<k> reads ===';

DROP TABLE IF EXISTS t_var_buckets;
DROP TABLE IF EXISTS t_var_norm;

CREATE TABLE t_var_buckets
(
    id UInt8,
    m Map(Variant(Bool, UInt8), UInt8),
    mt Map(Tuple(Variant(Bool, UInt8), String), UInt8),
    md Map(Variant(Date, UInt8), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    map_normalize_keys = 0;

CREATE TABLE t_var_norm
(
    id UInt8,
    m Map(Variant(Bool, UInt8), UInt8),
    mt Map(Tuple(Variant(Bool, UInt8), String), UInt8),
    md Map(Variant(Date, UInt8), UInt8)
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1;

INSERT INTO t_var_buckets
SELECT
    1,
    map(CAST(toUInt8(1), 'Variant(Bool, UInt8)'), toUInt8(7)),
    map((CAST(toUInt8(1), 'Variant(Bool, UInt8)'), 'x'), toUInt8(8)),
    map(CAST(toUInt8(1), 'Variant(Date, UInt8)'), toUInt8(9));
INSERT INTO t_var_norm SELECT * FROM t_var_buckets;

SELECT 'var_buckets_1',
    mapContains(m, CAST(toUInt8(1), 'Variant(Bool, UInt8)')),
    mapContains(m, CAST(true, 'Variant(Bool, UInt8)')),
    mapContains(mt, (CAST(toUInt8(1), 'Variant(Bool, UInt8)'), 'x')),
    mapContains(md, CAST(toUInt8(1), 'Variant(Date, UInt8)'))
FROM t_var_buckets SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'var_buckets_0',
    mapContains(m, CAST(toUInt8(1), 'Variant(Bool, UInt8)')),
    mapContains(m, CAST(true, 'Variant(Bool, UInt8)')),
    mapContains(mt, (CAST(toUInt8(1), 'Variant(Bool, UInt8)'), 'x')),
    mapContains(md, CAST(toUInt8(1), 'Variant(Date, UInt8)'))
FROM t_var_buckets SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'var_norm_1',
    mapContains(m, CAST(toUInt8(1), 'Variant(Bool, UInt8)')),
    mapContains(m, CAST(true, 'Variant(Bool, UInt8)')),
    mapContains(mt, (CAST(toUInt8(1), 'Variant(Bool, UInt8)'), 'x')),
    mapContains(md, CAST(toUInt8(1), 'Variant(Date, UInt8)'))
FROM t_var_norm SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'var_norm_0',
    mapContains(m, CAST(toUInt8(1), 'Variant(Bool, UInt8)')),
    mapContains(m, CAST(true, 'Variant(Bool, UInt8)')),
    mapContains(mt, (CAST(toUInt8(1), 'Variant(Bool, UInt8)'), 'x')),
    mapContains(md, CAST(toUInt8(1), 'Variant(Date, UInt8)'))
FROM t_var_norm SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_var_norm;
DROP TABLE t_var_buckets;

-- Explicit `exists_<k>` and `key_<k>` reads through `Buffer`, `Merge`, and `MaterializedView`
-- when wrapper and target declare different `Map` key types or timezones.
DROP TABLE IF EXISTS t_wrap_mv;
DROP TABLE IF EXISTS t_wrap_merge;
DROP TABLE IF EXISTS t_wrap_buf;
DROP TABLE IF EXISTS t_wrap_src;

CREATE TABLE t_wrap_src
(
    id UInt8,
    m Map(UInt32, UInt8),
    mtz Map(DateTime('UTC'), UInt8)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_wrap_src VALUES
    (1, {1: 7}, map(toDateTime('2020-01-01 00:00:00', 'UTC'), 7)),
    (2, {2: 9}, map(toDateTime('2020-01-01 08:00:00', 'UTC'), 9));

CREATE TABLE t_wrap_buf
(
    id UInt8,
    m Map(String, UInt8),
    mtz Map(DateTime('Asia/Shanghai'), UInt8)
)
ENGINE = Buffer(currentDatabase(), t_wrap_src, 1, 10000, 10000, 1000000, 1000000, 10000000, 10000000);

CREATE TABLE t_wrap_merge
(
    id UInt8,
    m Map(String, UInt8),
    mtz Map(DateTime('Asia/Shanghai'), UInt8)
)
ENGINE = Merge(currentDatabase(), '^t_wrap_src$');

CREATE MATERIALIZED VIEW t_wrap_mv
TO t_wrap_src
(
    id UInt8,
    m Map(String, UInt8),
    mtz Map(DateTime('Asia/Shanghai'), UInt8)
)
AS SELECT toUInt8(0) AS id, CAST(map(), 'Map(String, UInt8)') AS m, CAST(map(), 'Map(DateTime(\'Asia/Shanghai\'), UInt8)') AS mtz;

SELECT 'wrap_buf', id, m.exists_01, m.exists_1, m.key_01, m.key_1,
       mtz.`exists_2020-01-01 08:00:00`, mtz.`key_2020-01-01 08:00:00`
FROM t_wrap_buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_buf_where', id FROM t_wrap_buf
WHERE m.exists_01 = 0 AND mtz.`exists_2020-01-01 08:00:00` = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_buf_prewhere', id, m.exists_1, m.exists_01, m.key_1, mtz.`exists_2020-01-01 08:00:00`
FROM t_wrap_buf
PREWHERE m.exists_1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_buf_prewhere_only', id, m.exists_1
FROM t_wrap_buf
PREWHERE m.exists_1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_merge', id, m.exists_01, m.exists_1, m.key_01, m.key_1,
       mtz.`exists_2020-01-01 08:00:00`, mtz.`key_2020-01-01 08:00:00`
FROM t_wrap_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_merge_where', id FROM t_wrap_merge
WHERE m.exists_01 = 0 AND mtz.`exists_2020-01-01 08:00:00` = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_mv', id, m.exists_01, m.exists_1, m.key_01, m.key_1,
       mtz.`exists_2020-01-01 08:00:00`, mtz.`key_2020-01-01 08:00:00`
FROM t_wrap_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_mv_where', id FROM t_wrap_mv
WHERE m.exists_01 = 0 AND mtz.`exists_2020-01-01 08:00:00` = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_wrap_mv;
DROP TABLE t_wrap_merge;
DROP TABLE t_wrap_buf;
DROP TABLE t_wrap_src;

-- Cross-type `Merge` with a child `ALIAS` or child `ROW POLICY` referencing the same `exists_<k>`
-- subcolumn: child aliases and row policies must evaluate under child semantics while `Merge`
-- output and `WHERE` evaluate under `Merge` semantics.
DROP TABLE IF EXISTS t_wrap_alias_merge;
DROP TABLE IF EXISTS t_wrap_alias_src;
DROP TABLE IF EXISTS t_wrap_rp_merge;
DROP TABLE IF EXISTS t_wrap_rp_src;

CREATE TABLE t_wrap_alias_src
(
    id UInt8,
    m Map(UInt32, UInt8),
    x UInt8 ALIAS m.exists_01,
    y UInt8 ALIAS m.exists_1
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_wrap_alias_src VALUES (1, {1: 7}), (2, {2: 9});

CREATE TABLE t_wrap_alias_merge
(
    id UInt8,
    m Map(String, UInt8),
    x UInt8,
    y UInt8
)
ENGINE = Merge(currentDatabase(), '^t_wrap_alias_src$');

SELECT 'wrap_alias_select', id, m.exists_01, mapContains(m, '01'), m.exists_1, mapContains(m, '1'), x, y
FROM t_wrap_alias_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_alias_where', id, x, y
FROM t_wrap_alias_merge WHERE m.exists_01 = 0 AND m.exists_1 = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

CREATE TABLE t_wrap_rp_src
(
    id UInt8,
    m Map(UInt32, UInt8)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_wrap_rp_src VALUES (1, {1: 7}), (2, {2: 9});

CREATE TABLE t_wrap_rp_merge
(
    id UInt8,
    m Map(String, UInt8)
)
ENGINE = Merge(currentDatabase(), '^t_wrap_rp_src$');

DROP ROW POLICY IF EXISTS 06345_map_exists_rp ON t_wrap_rp_src;
CREATE ROW POLICY 06345_map_exists_rp ON t_wrap_rp_src USING m.exists_01 = 1 TO ALL;

SELECT 'wrap_rp_select', id, m.exists_01, m.exists_1, m.key_1
FROM t_wrap_rp_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wrap_rp_where', id, m.exists_1
FROM t_wrap_rp_merge WHERE m.exists_01 = 0
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP ROW POLICY 06345_map_exists_rp ON t_wrap_rp_src;

DROP TABLE t_wrap_rp_merge;
DROP TABLE t_wrap_rp_src;
DROP TABLE t_wrap_alias_merge;
DROP TABLE t_wrap_alias_src;

SELECT '=== 2. Renamed Nested leaf with temporal Map key timezone change (Wide basic/buckets + Compact marks/nomarks) ===';

DROP TABLE IF EXISTS t_nested_tz_rename_wb;
DROP TABLE IF EXISTS t_nested_tz_rename_wbk;
DROP TABLE IF EXISTS t_nested_tz_rename_cm;
DROP TABLE IF EXISTS t_nested_tz_rename_cnm;

CREATE TABLE t_nested_tz_rename_wb (`n.m` Array(Map(DateTime('UTC'), UInt8)), `n.other` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';

CREATE TABLE t_nested_tz_rename_wbk (`n.m` Array(Map(DateTime('UTC'), UInt8)), `n.other` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';

CREATE TABLE t_nested_tz_rename_cm (`n.m` Array(Map(DateTime('UTC'), UInt8)), `n.other` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 100000000, write_marks_for_substreams_in_compact_parts = 1;

CREATE TABLE t_nested_tz_rename_cnm (`n.m` Array(Map(DateTime('UTC'), UInt8)), `n.other` Array(UInt8))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 100000000, write_marks_for_substreams_in_compact_parts = 0;

INSERT INTO t_nested_tz_rename_wb SELECT [map(toDateTime('2020-01-01 00:00:00', 'UTC'), toUInt8(7))], [42];
INSERT INTO t_nested_tz_rename_wbk SELECT [map(toDateTime('2020-01-01 00:00:00', 'UTC'), toUInt8(7))], [42];
INSERT INTO t_nested_tz_rename_cm SELECT [map(toDateTime('2020-01-01 00:00:00', 'UTC'), toUInt8(7))], [42];
INSERT INTO t_nested_tz_rename_cnm SELECT [map(toDateTime('2020-01-01 00:00:00', 'UTC'), toUInt8(7))], [42];

SYSTEM STOP MERGES t_nested_tz_rename_wb;
SYSTEM STOP MERGES t_nested_tz_rename_wbk;
SYSTEM STOP MERGES t_nested_tz_rename_cm;
SYSTEM STOP MERGES t_nested_tz_rename_cnm;

ALTER TABLE t_nested_tz_rename_wb MODIFY COLUMN `n.m` Array(Map(DateTime('Asia/Shanghai'), UInt8)) SETTINGS alter_sync = 0;
ALTER TABLE t_nested_tz_rename_wb RENAME COLUMN `n.m` TO `n.renamed` SETTINGS alter_sync = 0;

ALTER TABLE t_nested_tz_rename_wbk MODIFY COLUMN `n.m` Array(Map(DateTime('Asia/Shanghai'), UInt8)) SETTINGS alter_sync = 0;
ALTER TABLE t_nested_tz_rename_wbk RENAME COLUMN `n.m` TO `n.renamed` SETTINGS alter_sync = 0;

ALTER TABLE t_nested_tz_rename_cm MODIFY COLUMN `n.m` Array(Map(DateTime('Asia/Shanghai'), UInt8)) SETTINGS alter_sync = 0;
ALTER TABLE t_nested_tz_rename_cm RENAME COLUMN `n.m` TO `n.renamed` SETTINGS alter_sync = 0;

ALTER TABLE t_nested_tz_rename_cnm MODIFY COLUMN `n.m` Array(Map(DateTime('Asia/Shanghai'), UInt8)) SETTINGS alter_sync = 0;
ALTER TABLE t_nested_tz_rename_cnm RENAME COLUMN `n.m` TO `n.renamed` SETTINGS alter_sync = 0;

SELECT 'wb',
    `n.renamed.exists_2020-01-01 08:00:00`,
    `n.renamed.key_2020-01-01 08:00:00`,
    arrayMap(m -> mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')), `n.renamed`),
    `n.other`
FROM t_nested_tz_rename_wb SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'wbk',
    `n.renamed.exists_2020-01-01 08:00:00`,
    `n.renamed.key_2020-01-01 08:00:00`,
    arrayMap(m -> mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')), `n.renamed`),
    `n.other`
FROM t_nested_tz_rename_wbk SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'cm',
    `n.renamed.exists_2020-01-01 08:00:00`,
    `n.renamed.key_2020-01-01 08:00:00`,
    arrayMap(m -> mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')), `n.renamed`),
    `n.other`
FROM t_nested_tz_rename_cm SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'cnm',
    `n.renamed.exists_2020-01-01 08:00:00`,
    `n.renamed.key_2020-01-01 08:00:00`,
    arrayMap(m -> mapContains(m, toDateTime('2020-01-01 08:00:00', 'Asia/Shanghai')), `n.renamed`),
    `n.other`
FROM t_nested_tz_rename_cnm SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_nested_tz_rename_wb;
SYSTEM START MERGES t_nested_tz_rename_wbk;
SYSTEM START MERGES t_nested_tz_rename_cm;
SYSTEM START MERGES t_nested_tz_rename_cnm;

DROP TABLE t_nested_tz_rename_wb;
DROP TABLE t_nested_tz_rename_wbk;
DROP TABLE t_nested_tz_rename_cm;
DROP TABLE t_nested_tz_rename_cnm;

SELECT '=== 3. Merge child with real dotted column shadowing cross-type Map subcolumn + ALIAS ===';

DROP TABLE IF EXISTS t_shadow_merge;
DROP TABLE IF EXISTS t_shadow_src;

CREATE TABLE t_shadow_src
(
    id UInt8,
    m Map(UInt32, UInt8),
    `m.key_01` UInt8,
    x UInt8 ALIAS id
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_src VALUES (1, {1: 99}, 41), (2, {2: 88}, 42);

CREATE TABLE t_shadow_merge
(
    id UInt8,
    m Map(String, UInt8),
    x UInt8
)
ENGINE = Merge(currentDatabase(), '^t_shadow_src$');

SELECT 'shadow_select', id, m.key_01, x
FROM t_shadow_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'shadow_both', id, m, m.key_01
FROM t_shadow_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'shadow_where', id, m.key_01
FROM t_shadow_merge WHERE m.key_01 = 41
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_shadow_merge;
DROP TABLE t_shadow_src;

SELECT '=== 4. Merge PREWHERE on nested Map key timezone change + zero-disclosure sibling values ===';

DROP TABLE IF EXISTS t_nested_tz_merge;
DROP TABLE IF EXISTS t_nested_tz_src;

CREATE TABLE t_nested_tz_src
(
    id UInt8,
    t Tuple(m Map(DateTime('UTC'), String))
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_nested_tz_src VALUES
    (1, tuple(map(toDateTime('2020-01-01 00:00:00', 'UTC'), '7', toDateTime('2020-01-02 00:00:00', 'UTC'), 'not_a_number'))),
    (2, tuple(map(toDateTime('2020-01-02 00:00:00', 'UTC'), 'still_not_a_number')));

CREATE TABLE t_nested_tz_merge
(
    id UInt8,
    t Tuple(m Map(DateTime('Asia/Shanghai'), String))
)
ENGINE = Merge(currentDatabase(), '^t_nested_tz_src$');

SELECT 'merge_nested_tz_prewhere', id, `t.m.exists_2020-01-01 08:00:00`, `t.m.key_2020-01-01 08:00:00`
FROM t_nested_tz_merge
PREWHERE `t.m.exists_2020-01-01 08:00:00` = 1
ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'merge_nested_tz_where', id, `t.m.exists_2020-01-01 08:00:00`, `t.m.key_2020-01-01 08:00:00`
FROM t_nested_tz_merge
WHERE `t.m.exists_2020-01-01 08:00:00` = 1
ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, optimize_move_to_prewhere = 1;

DROP TABLE t_nested_tz_merge;

CREATE TABLE t_nested_tz_merge
(
    id UInt8,
    t Tuple(m Map(DateTime('Asia/Shanghai'), UInt64))
)
ENGINE = Merge(currentDatabase(), '^t_nested_tz_src$');

SELECT 'merge_nested_tz_valcast', id, `t.m.exists_2020-01-01 08:00:00`, `t.m.key_2020-01-01 08:00:00`
FROM t_nested_tz_merge
WHERE `t.m.exists_2020-01-01 08:00:00` = 1
ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_nested_tz_merge;
DROP TABLE t_nested_tz_src;

DROP TABLE IF EXISTS t_nodisc_mt;
CREATE TABLE t_nodisc_mt
(
    id UInt8,
    m Map(String, String)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_nodisc_mt;
INSERT INTO t_nodisc_mt VALUES (1, {'1': '7', '2': 'secret_unconvertible_val', 'not_a_num': 'secret_val2'});
ALTER TABLE t_nodisc_mt MODIFY COLUMN m Map(UInt32, UInt64) SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT 'mt_nodisc', id, m.exists_1, m.key_1
FROM t_nodisc_mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SYSTEM START MERGES t_nodisc_mt;
DROP TABLE t_nodisc_mt;

DROP TABLE IF EXISTS t_block_indep_together;
DROP TABLE IF EXISTS t_block_indep_separate;
CREATE TABLE t_block_indep_together (id UInt8, m Map(String, UInt8)) ENGINE = Memory;
CREATE TABLE t_block_indep_separate (id UInt8, m Map(String, UInt8)) ENGINE = Memory;
INSERT INTO t_block_indep_together VALUES (0, {'257': 7}), (1, {'bad': 8});
INSERT INTO t_block_indep_separate VALUES (0, {'257': 7});
INSERT INTO t_block_indep_separate VALUES (1, {'bad': 8});
ALTER TABLE t_block_indep_together MODIFY COLUMN m Map(UInt8, UInt8);
ALTER TABLE t_block_indep_separate MODIFY COLUMN m Map(UInt8, UInt8);

SELECT 'block_indep_together', id, m.key_1, m.exists_1
FROM t_block_indep_together ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'block_indep_separate', id, m.key_1, m.exists_1
FROM t_block_indep_separate ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_block_indep_together;
DROP TABLE t_block_indep_separate;

DROP TABLE IF EXISTS t_tuple_grow_merge;
DROP TABLE IF EXISTS t_tuple_grow_src;
CREATE TABLE t_tuple_grow_src (t Tuple(Map(UInt32, UInt8))) ENGINE = Memory;
INSERT INTO t_tuple_grow_src SELECT tuple(map(toUInt32(1), toUInt8(7)));
CREATE TABLE t_tuple_grow_merge (t Tuple(Map(String, UInt8), Map(String, UInt8)))
ENGINE = Merge(currentDatabase(), '^t_tuple_grow_src$');

SELECT 'tuple_grow_full', t FROM t_tuple_grow_merge;
SELECT 'tuple_grow_subcol', `t.2.key_a`, `t.2.exists_a`, `t.1.key_1`, `t.1.exists_1`
FROM t_tuple_grow_merge SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_tuple_grow_merge;
DROP TABLE t_tuple_grow_src;

SELECT '=== 5. Flattened Nested missing-leaf DEFAULT + non-Nested sibling + bucketed NaN exists ===';

-- 5a. Flattened Nested column `n.m` added with non-zero DEFAULT after part creation: reading
-- `n.m.exists_<k>` / `n.m.key_<k>` must honor the DEFAULT expression instead of synthesizing empty
-- default values from collected `n` (which only physically holds `n.i`).
DROP TABLE IF EXISTS t_nested_def_wide;
DROP TABLE IF EXISTS t_nested_def_compact;

CREATE TABLE t_nested_def_wide (`n.i` Array(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_nested_def_wide VALUES ([10, 20]);
ALTER TABLE t_nested_def_wide ADD COLUMN `n.m` Array(Map(String, UInt8)) DEFAULT arrayMap(x -> map('a', toUInt8(x)), `n.i`);

SELECT 'nested_def_wide', `n.m.exists_a`, `n.m.key_a`, `n.m` FROM t_nested_def_wide SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_def_wide;

CREATE TABLE t_nested_def_compact (`n.i` Array(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 100000000, write_marks_for_substreams_in_compact_parts = 1;

INSERT INTO t_nested_def_compact VALUES ([10, 20]);
ALTER TABLE t_nested_def_compact ADD COLUMN `n.m` Array(Map(String, UInt8)) DEFAULT arrayMap(x -> map('a', toUInt8(x)), `n.i`);

SELECT 'nested_def_compact', `n.m.exists_a`, `n.m.key_a`, `n.m` FROM t_nested_def_compact SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_nested_def_compact;

-- 5b. Flattened `n.m` leaf cleared via ALTER CLEAR COLUMN with DEFAULT: `CLEAR COLUMN` clears the
-- column in the part (materialized synchronously via `mutations_sync = 2`), and reading
-- `n.m.exists_<k>` / `n.m.key_<k>` must still evaluate the DEFAULT expression instead of zeros.
DROP TABLE IF EXISTS t_nested_drop_def;
CREATE TABLE t_nested_drop_def
(
    id UInt8,
    `n.i` Array(UInt64),
    `n.m` Array(Map(String, UInt8)) DEFAULT arrayMap(x -> map('a', toUInt8(x)), `n.i`)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_nested_drop_def VALUES (1, [10, 20], [{'a': 1}, {'a': 2}]);
ALTER TABLE t_nested_drop_def CLEAR COLUMN `n.m` SETTINGS mutations_sync = 2;

SELECT 'nested_clear_def', id, `n.m.exists_a`, `n.m.key_a`, `n.m`
FROM t_nested_drop_def ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_nested_drop_def;

-- 5c. Bucketed Map with non-canonical Float64 NaN bits (e.g. negative NaN `-nan`): explicit
-- `m.exists_nan` and `m.key_nan` must find stored NaN regardless of sign/payload bits (the bucket
-- hash of stored NaN bits can differ from canonical `nan`, so both must read the whole Map).
DROP TABLE IF EXISTS t_bucket_nan;
CREATE TABLE t_bucket_nan
(
    id UInt8,
    m Map(Float64, UInt8)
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

INSERT INTO t_bucket_nan
SELECT 1, map(reinterpretAsFloat64(toUInt64(0xFFF8000000000001)), toUInt8(42), toFloat64(1.0), toUInt8(10));
INSERT INTO t_bucket_nan
SELECT 2, map(reinterpretAsFloat64(toUInt64(0x7FF8000000000007)), toUInt8(55), toFloat64(2.0), toUInt8(20));
INSERT INTO t_bucket_nan
SELECT 3, map(toFloat64(3.0), toUInt8(30));

SELECT 'bucket_nan_subcol', id, m.exists_nan, m.key_nan, `m.exists_-nan`, `m.key_-nan`
FROM t_bucket_nan ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_bucket_nan;
