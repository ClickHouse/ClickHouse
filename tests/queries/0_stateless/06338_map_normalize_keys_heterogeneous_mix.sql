-- Tags: no-replicated-database

-- Heterogeneous & mixed-part matrix for `map_normalize_keys`:
-- 1. Pre-merge mix of un-normalized (`map_normalize_keys=0`, basic/with_buckets, Wide/Compact)
--    and normalized (`map_normalize_keys=1`) parts + post-merge normalization.
-- 2. `REPLACE PARTITION` injecting un-normalized basic & with_buckets parts into a normalized table.
-- 3. Fail-closed mutations (`UPDATE`/`DELETE`/lightweight `UPDATE`) on un-stamped legacy Wide & Compact
--    parts (including `Tuple(m Map)`), `1 -> 0 -> 1` setting toggles, and direct Map mutations.
-- 4. Schema evolution (`ADD COLUMN DEFAULT`, `MODIFY COLUMN` from ineligible `UInt64`/`Variant` to
--    normalizable `Map(String, ...)` and between eligible value types).

SET allow_suspicious_variant_types = 1;
SET allow_experimental_variant_type = 1;
SET enable_analyzer = 1;

SELECT '=== 1. Pre-merge Wide/Compact + basic/with_buckets + 0->1 toggle ===';

DROP TABLE IF EXISTS t_het_toggle;
CREATE TABLE t_het_toggle
(
    id UInt64,
    m Map(String, Int64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

-- Part 1: Wide, map_normalize_keys=0, basic, reverse-sorted 32 keys + duplicates + empty key + UTF-8
INSERT INTO t_het_toggle
SELECT
    number AS id,
    mapFromArrays(
        arrayConcat(
            arrayMap(i -> concat('k_', leftPad(toString(31 - i), 2, '0')), range(32)),
            ['dup', 'dup', '', 'π', 'a\0b']
        ),
        arrayConcat(
            arrayMap(i -> toInt64(number * 1000 + (31 - i)), range(32)),
            [toInt64(111), toInt64(999), toInt64(7), toInt64(314), toInt64(42)]
        )
    )
FROM numbers(5);

-- Part 2: Compact, map_normalize_keys=0, with_buckets, reverse-sorted 24 keys
ALTER TABLE t_het_toggle MODIFY SETTING
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    min_bytes_for_wide_part = 1000000000,
    min_rows_for_wide_part = 1000000000;

INSERT INTO t_het_toggle
SELECT
    number + 100 AS id,
    mapFromArrays(
        arrayConcat(
            arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)),
            ['dup', 'dup', '']
        ),
        arrayConcat(
            arrayMap(i -> toInt64((number + 100) * 1000 + (23 - i)), range(24)),
            [toInt64(222), toInt64(888), toInt64(9)]
        )
    )
FROM numbers(5);

-- Enable map_normalize_keys=1 with asymmetric basic(L0) / with_buckets(merged)
ALTER TABLE t_het_toggle MODIFY SETTING
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

-- Part 3: Wide, map_normalize_keys=1, basic
INSERT INTO t_het_toggle
SELECT
    number + 200 AS id,
    mapFromArrays(
        arrayConcat(
            arrayMap(i -> concat('k_', leftPad(toString(31 - i), 2, '0')), range(32)),
            ['dup', 'dup', '', 'π', 'a\0b']
        ),
        arrayConcat(
            arrayMap(i -> toInt64((number + 200) * 1000 + (31 - i)), range(32)),
            [toInt64(333), toInt64(777), toInt64(11), toInt64(315), toInt64(43)]
        )
    )
FROM numbers(5);

-- Part 4: Compact, map_normalize_keys=1, basic
ALTER TABLE t_het_toggle MODIFY SETTING min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_het_toggle
SELECT
    number + 300 AS id,
    mapFromArrays(
        arrayConcat(
            arrayMap(i -> concat('k_', leftPad(toString(19 - i), 2, '0')), range(20)),
            ['dup', 'dup', '']
        ),
        arrayConcat(
            arrayMap(i -> toInt64((number + 300) * 1000 + (19 - i)), range(20)),
            [toInt64(444), toInt64(666), toInt64(13)]
        )
    )
FROM numbers(5);

-- Pre-merge parity check across all 4 heterogeneous parts (opt=1 vs opt=0 must be 0 diffs)
SELECT count() AS pre_merge_diffs
FROM
(
    SELECT id, m['k_00'] AS v0, m['k_15'] AS v15, m['k_16'] AS v16, m['k_31'] AS v31,
           m['dup'] AS vd, m[''] AS ve, m['π'] AS vu, m['a\0b'] AS vn, m['absent'] AS va,
           mapContains(m, 'k_00') AS e0, mapContains(m, 'k_31') AS e31, mapContains(m, '') AS ee, mapContains(m, 'absent') AS ea
    FROM t_het_toggle
    SETTINGS optimize_functions_to_subcolumns = 1
) AS a
FULL OUTER JOIN
(
    SELECT id, m['k_00'] AS v0, m['k_15'] AS v15, m['k_16'] AS v16, m['k_31'] AS v31,
           m['dup'] AS vd, m[''] AS ve, m['π'] AS vu, m['a\0b'] AS vn, m['absent'] AS va,
           mapContains(m, 'k_00') AS e0, mapContains(m, 'k_31') AS e31, mapContains(m, '') AS ee, mapContains(m, 'absent') AS ea
    FROM t_het_toggle
    SETTINGS optimize_functions_to_subcolumns = 0
) AS b USING (id)
WHERE (a.v0, a.v15, a.v16, a.v31, a.vd, a.ve, a.vu, a.vn, a.va, a.e0, a.e31, a.ee, a.ea)
   != (b.v0, b.v15, b.v16, b.v31, b.vd, b.ve, b.vu, b.vn, b.va, b.e0, b.e31, b.ee, b.ea);

-- Merge all 4 heterogeneous parts into a single normalized with_buckets Wide part
ALTER TABLE t_het_toggle MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
OPTIMIZE TABLE t_het_toggle FINAL;

SELECT
    count() AS rows,
    countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))) AS unsorted_rows,
    sum(m['k_00']),
    sum(m['k_15']),
    sum(m['dup']),
    sum(m['']),
    sum(m['π']),
    sum(m['a\0b']),
    sum(mapContains(m, 'k_31')),
    sum(mapContains(m, 'absent'))
FROM t_het_toggle
SETTINGS optimize_functions_to_subcolumns = 1;

SELECT
    count() AS rows,
    countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))) AS unsorted_rows,
    sum(m['k_00']),
    sum(m['k_15']),
    sum(m['dup']),
    sum(m['']),
    sum(m['π']),
    sum(m['a\0b']),
    sum(mapContains(m, 'k_31')),
    sum(mapContains(m, 'absent'))
FROM t_het_toggle
SETTINGS optimize_functions_to_subcolumns = 0;

-- Second merge of already-normalized parts (tests fast-path skip of NormalizeMapKeysMergeStep)
INSERT INTO t_het_toggle VALUES (400, {'k_31': 1, 'k_00': 2, 'dup': 555, 'dup': 1});
OPTIMIZE TABLE t_het_toggle FINAL;
SELECT count(), countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))), sum(m['dup']) FROM t_het_toggle;
CHECK TABLE t_het_toggle SETTINGS check_query_single_value_result = 1;

DROP TABLE t_het_toggle;

SELECT '=== 2. REPLACE PARTITION injecting un-normalized basic & with_buckets parts ===';

DROP TABLE IF EXISTS t_src_raw_basic;
DROP TABLE IF EXISTS t_src_raw_buckets;
DROP TABLE IF EXISTS t_dst_norm;

CREATE TABLE t_src_raw_basic (p UInt8, id UInt64, m Map(String, Int64))
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0, min_bytes_for_wide_part = 0;

CREATE TABLE t_src_raw_buckets (p UInt8, id UInt64, m Map(String, Int64))
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets', map_normalize_keys = 0, min_bytes_for_wide_part = 0;

CREATE TABLE t_dst_norm (p UInt8, id UInt64, m Map(String, Int64))
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_src_raw_basic
SELECT 1, number, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(25 - i), 2, '0')), range(26)), arrayMap(i -> toInt64(number * 100 + (25 - i)), range(26))) FROM numbers(4);

INSERT INTO t_src_raw_buckets
SELECT 2, number, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(25 - i), 2, '0')), range(26)), arrayMap(i -> toInt64((number + 10) * 100 + (25 - i)), range(26))) FROM numbers(4);

INSERT INTO t_dst_norm
SELECT 3, number, mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(25 - i), 2, '0')), range(26)), arrayMap(i -> toInt64((number + 20) * 100 + (25 - i)), range(26))) FROM numbers(4);

ALTER TABLE t_dst_norm REPLACE PARTITION 1 FROM t_src_raw_basic;
ALTER TABLE t_dst_norm REPLACE PARTITION 2 FROM t_src_raw_buckets;

-- Add normalized parts into partitions 1 and 2 so each partition is heterogeneous pre-merge
INSERT INTO t_dst_norm VALUES (1, 99, {'z': 1, 'k_00': 77, 'k_25': 88}), (2, 99, {'z': 2, 'k_00': 78, 'k_25': 89});

SELECT p, sum(m['k_00']), sum(m['k_13']), sum(m['k_25']), sum(mapContains(m, 'k_00')), sum(mapContains(m, 'nope'))
FROM t_dst_norm GROUP BY p ORDER BY p SETTINGS optimize_functions_to_subcolumns = 1;
SELECT p, sum(m['k_00']), sum(m['k_13']), sum(m['k_25']), sum(mapContains(m, 'k_00')), sum(mapContains(m, 'nope'))
FROM t_dst_norm GROUP BY p ORDER BY p SETTINGS optimize_functions_to_subcolumns = 0;

OPTIMIZE TABLE t_dst_norm FINAL;
SELECT count(), countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))), sum(m['k_00']), sum(m['k_25'])
FROM t_dst_norm SETTINGS optimize_functions_to_subcolumns = 1;
CHECK TABLE t_dst_norm SETTINGS check_query_single_value_result = 1;

DROP TABLE t_src_raw_basic;
DROP TABLE t_src_raw_buckets;
DROP TABLE t_dst_norm;

SELECT '=== 3. Fail-closed mutations on un-stamped legacy Wide & Compact parts + Tuple + 1->0->1 ===';

DROP TABLE IF EXISTS t_het_mut;
CREATE TABLE t_het_mut
(
    id UInt64,
    tag String,
    m Map(String, Int64),
    t Tuple(a Int64, m Map(String, Int64))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

-- Part 1 (Wide, un-normalized): 24 reverse-sorted keys in both m and t.m
INSERT INTO t_het_mut
SELECT
    number,
    'init',
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64(number * 100 + (23 - i)), range(24))),
    tuple(toInt64(number), mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64(number * 1000 + (23 - i)), range(24))))
FROM numbers(4);

-- Part 2 (Compact, un-normalized): 24 reverse-sorted keys in both m and t.m
ALTER TABLE t_het_mut MODIFY SETTING min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
INSERT INTO t_het_mut
SELECT
    number + 10,
    'init',
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64((number + 10) * 100 + (23 - i)), range(24))),
    tuple(toInt64(number + 10), mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64((number + 10) * 1000 + (23 - i)), range(24))))
FROM numbers(4);

-- Switch table to map_normalize_keys = 1 WITHOUT merging legacy parts
ALTER TABLE t_het_mut MODIFY SETTING map_normalize_keys = 1;

-- Heavy non-map UPDATE + DELETE: hardlinked Wide / pass-through Compact MUST NOT be falsely stamped normalized!
ALTER TABLE t_het_mut UPDATE tag = 'mut1' WHERE id % 2 = 0 SETTINGS mutations_sync = 1;
ALTER TABLE t_het_mut DELETE WHERE id = 3 SETTINGS mutations_sync = 1;

-- Verify opt=1 vs opt=0 exact parity on mutated un-stamped parts (including Tuple child m!)
SELECT id, tag, m['k_00'], m['k_12'], m['k_23'], t.m['k_00'], t.m['k_23'], mapContains(m, 'k_00'), mapContains(t.m, 'k_23')
FROM t_het_mut ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, tag, m['k_00'], m['k_12'], m['k_23'], t.m['k_00'], t.m['k_23'], mapContains(m, 'k_00'), mapContains(t.m, 'k_23')
FROM t_het_mut ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Lightweight UPDATE creating patch parts on mixed legacy parts
UPDATE t_het_mut SET tag = 'lw1' WHERE id = 10;
SELECT id, tag, m['k_00'], t.m['k_23'] FROM t_het_mut WHERE id = 10 SETTINGS optimize_functions_to_subcolumns = 1;

-- Direct Map mutation under map_normalize_keys=1 must normalize the newly written Map column
ALTER TABLE t_het_mut UPDATE m = map('z', toInt64(1), 'a', toInt64(2), 'm', toInt64(3)) WHERE id = 0 SETTINGS mutations_sync = 1;
SELECT id, mapKeys(m), m['a'], m['z'] FROM t_het_mut WHERE id = 0 SETTINGS optimize_functions_to_subcolumns = 1;

-- Merge to normalize everything, then toggle 1 -> 0 -> mutate -> insert raw -> toggle 0 -> 1
ALTER TABLE t_het_mut MODIFY SETTING min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
OPTIMIZE TABLE t_het_mut FINAL;
SELECT countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))), countIf(mapKeys(t.m) != arraySort(arrayDistinct(mapKeys(t.m)))) FROM t_het_mut;

ALTER TABLE t_het_mut MODIFY SETTING map_normalize_keys = 0;
ALTER TABLE t_het_mut UPDATE tag = 'back0' WHERE id = 1 SETTINGS mutations_sync = 1;
INSERT INTO t_het_mut VALUES (50, 'raw50', {'z': 50, 'k_00': 500, 'a': 5}, (50, {'z': 500, 'k_00': 5000, 'a': 50}));
ALTER TABLE t_het_mut MODIFY SETTING map_normalize_keys = 1;

SELECT id, tag, m['a'], m['k_00'], m['z'], t.m['a'], t.m['k_00']
FROM t_het_mut WHERE id IN (0, 1, 50) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, tag, m['a'], m['k_00'], m['z'], t.m['a'], t.m['k_00']
FROM t_het_mut WHERE id IN (0, 1, 50) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

OPTIMIZE TABLE t_het_mut FINAL;
SELECT count(), countIf(mapKeys(m) != arraySort(arrayDistinct(mapKeys(m)))), countIf(mapKeys(t.m) != arraySort(arrayDistinct(mapKeys(t.m)))) FROM t_het_mut;
CHECK TABLE t_het_mut SETTINGS check_query_single_value_result = 1;

DROP TABLE t_het_mut;

SELECT '=== 4. Schema evolution: ADD COLUMN DEFAULT + MODIFY COLUMN (ineligible -> eligible) ===';

DROP TABLE IF EXISTS t_het_evo;
CREATE TABLE t_het_evo
(
    id UInt64,
    m1 Map(String, Int32),
    m_uint Map(UInt64, Int64),
    m_var Map(String, Variant(Int64, String))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0;

-- Part 1: m1 normalized, m_uint & m_var ineligible (reverse-ordered keys: 20..1 and 'z'..'a')
INSERT INTO t_het_evo
SELECT
    number,
    map('z', toInt32(number + 1), 'a', toInt32(number + 2)),
    mapFromArrays(arrayMap(i -> toUInt64(25 - i), range(20)), arrayMap(i -> toInt64(number * 100 + (25 - i)), range(20))),
    mapFromArrays(
        arrayMap(i -> concat('v_', leftPad(toString(19 - i), 2, '0')), range(20)),
        arrayMap(i -> CAST(toString(number * 100 + (19 - i)), 'Variant(Int64, String)'), range(20))
    )
FROM numbers(3);

-- ADD COLUMN with unsorted DEFAULT expression
ALTER TABLE t_het_evo ADD COLUMN m_added Map(String, Int64) DEFAULT map('z', 10, 'a', 20, 'm', 30);

SELECT id, m_added['a'], m_added['m'], m_added['z'], mapContains(m_added, 'a') FROM t_het_evo ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m_added['a'], m_added['m'], m_added['z'], mapContains(m_added, 'a') FROM t_het_evo ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Evolve m1 (String->String), m_uint (UInt64->String: ineligible -> normalizable!), m_var (Variant->String: ineligible -> normalizable!)
ALTER TABLE t_het_evo MODIFY COLUMN m1 Map(String, String) SETTINGS mutations_sync = 1;
ALTER TABLE t_het_evo MODIFY COLUMN m_uint Map(String, Int64) SETTINGS mutations_sync = 1;
ALTER TABLE t_het_evo MODIFY COLUMN m_var Map(String, String) SETTINGS mutations_sync = 1;

-- Pre-merge reads on evolved columns (opt=1 vs opt=0 must match 100%!)
SELECT id, m1['a'], m1['z'], m_uint['6'], m_uint['25'], m_var['v_00'], m_var['v_19'], m_added['a'], m_added['z']
FROM t_het_evo ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m1['a'], m1['z'], m_uint['6'], m_uint['25'], m_var['v_00'], m_var['v_19'], m_added['a'], m_added['z']
FROM t_het_evo ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Insert Part 2 and merge -> all 4 Map columns must become strictly sorted!
INSERT INTO t_het_evo VALUES (10, {'z': '1', 'a': '2'}, {'25': 9, '6': 8}, {'v_19': 'x', 'v_00': 'y'}, {'z': 1, 'a': 2});
OPTIMIZE TABLE t_het_evo FINAL;

SELECT
    count(),
    countIf(mapKeys(m1) != arraySort(arrayDistinct(mapKeys(m1)))),
    countIf(mapKeys(m_uint) != arraySort(arrayDistinct(mapKeys(m_uint)))),
    countIf(mapKeys(m_var) != arraySort(arrayDistinct(mapKeys(m_var)))),
    countIf(mapKeys(m_added) != arraySort(arrayDistinct(mapKeys(m_added))))
FROM t_het_evo;
CHECK TABLE t_het_evo SETTINGS check_query_single_value_result = 1;

DROP TABLE t_het_evo;

SELECT 'OK';
