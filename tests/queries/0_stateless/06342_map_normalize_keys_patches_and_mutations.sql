-- Tags: no-replicated-database

-- Patch parts, `ATTACH TABLE` guardrails, `MutateTask` Path A/B, Column TTL DEFAULT reset,
-- and renamed-column pending patch normalization for `map_normalize_keys`.

SET enable_analyzer = 1;

SELECT '=== 1. Un-normalized lightweight UPDATE patch part applied during merge (horizontal + vertical) ===';

DROP TABLE IF EXISTS t_het_patch_merge;
CREATE TABLE t_het_patch_merge
(
    id UInt64,
    m Map(String, Int64),
    t Tuple(a Int64, m Map(String, Int64))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1;

-- Base part written normalized (stamped map_normalize_keys = true)
INSERT INTO t_het_patch_merge VALUES (1, {'a': 10, 'b': 20}, (1, {'a': 100})), (2, {'c': 30}, (2, {'c': 300}));

-- Toggle off -> lightweight UPDATE writes an un-normalized patch part with 24 reverse-sorted keys -> toggle back on
ALTER TABLE t_het_patch_merge MODIFY SETTING map_normalize_keys = 0;
UPDATE t_het_patch_merge
SET
    m = mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64(1000 + (23 - i)), range(24))),
    t = (1, map('z', toInt64(9), 'a', toInt64(8), 'm', toInt64(7)))
WHERE id = 1
SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_het_patch_merge MODIFY SETTING map_normalize_keys = 1;

-- Pre-merge read across normalized base + un-normalized patch
SELECT id, m['k_00'], m['k_23'], t.m['a'], t.m['z'] FROM t_het_patch_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['k_00'], m['k_23'], t.m['a'], t.m['z'] FROM t_het_patch_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Horizontal merge (single base part + patch) AND vertical merge (after adding second part + patch)
OPTIMIZE TABLE t_het_patch_merge FINAL;
SELECT id, m['k_00'], m['k_12'], m['k_23'], mapContains(m, 'k_00'), t.m['a'], t.m['z'],
       mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))),
       mapKeys(t.m) = arraySort(arrayDistinct(mapKeys(t.m)))
FROM t_het_patch_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m['k_00'], m['k_12'], m['k_23'], mapContains(m, 'k_00'), t.m['a'], t.m['z'],
       mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))),
       mapKeys(t.m) = arraySort(arrayDistinct(mapKeys(t.m)))
FROM t_het_patch_merge ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- Second part + un-normalized patch to exercise multi-part vertical merge
INSERT INTO t_het_patch_merge VALUES (3, {'a': 1}, (3, {'a': 2}));
ALTER TABLE t_het_patch_merge MODIFY SETTING map_normalize_keys = 0;
UPDATE t_het_patch_merge SET m = map('z', toInt64(99), 'a', toInt64(11), 'z', toInt64(55)) WHERE id = 3 SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_het_patch_merge MODIFY SETTING map_normalize_keys = 1;
OPTIMIZE TABLE t_het_patch_merge FINAL;
SELECT id, mapKeys(m), m['a'], m['z'] FROM t_het_patch_merge WHERE id = 3 SETTINGS optimize_functions_to_subcolumns = 1;
-- Normalized patch part (map_normalize_keys=1 stays ON!) + vertical merge (exercises patchPartsNeedMapNormalization column loop)
UPDATE t_het_patch_merge SET m = map('d', toInt64(4), 'a', toInt64(2), 'c', toInt64(3)) WHERE id = 2 SETTINGS enable_lightweight_update = 1;
OPTIMIZE TABLE t_het_patch_merge FINAL;
SELECT id, mapKeys(m), m['a'], m['d'] FROM t_het_patch_merge WHERE id = 2 SETTINGS optimize_functions_to_subcolumns = 1;

-- Explicit horizontal merge table (vertical_merge_algorithm disabled) with BOTH normalized AND un-normalized patches
DROP TABLE IF EXISTS t_het_patch_horiz;
CREATE TABLE t_het_patch_horiz (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1000000,
    vertical_merge_algorithm_min_columns_to_activate = 1000;

INSERT INTO t_het_patch_horiz VALUES (1, {'b': 2, 'a': 1});
UPDATE t_het_patch_horiz SET m = map('c', toInt64(3), 'a', toInt64(10)) WHERE id = 1 SETTINGS enable_lightweight_update = 1;
OPTIMIZE TABLE t_het_patch_horiz FINAL;
SELECT id, mapKeys(m), m['a'], m['c'] FROM t_het_patch_horiz SETTINGS optimize_functions_to_subcolumns = 1;

INSERT INTO t_het_patch_horiz VALUES (2, {'x': 1});
ALTER TABLE t_het_patch_horiz MODIFY SETTING map_normalize_keys = 0;
UPDATE t_het_patch_horiz SET m = map('z', toInt64(9), 'a', toInt64(8)) WHERE id = 2 SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_het_patch_horiz MODIFY SETTING map_normalize_keys = 1;
OPTIMIZE TABLE t_het_patch_horiz FINAL;
SELECT id, mapKeys(m), m['a'], m['z'] FROM t_het_patch_horiz ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
CHECK TABLE t_het_patch_horiz SETTINGS check_query_single_value_result = 1;
DROP TABLE t_het_patch_horiz;

CHECK TABLE t_het_patch_merge SETTINGS check_query_single_value_result = 1;
DROP TABLE t_het_patch_merge;

SELECT '=== 2. Full-definition ATTACH TABLE enforces map_normalize_keys guardrails ===';

DROP TABLE IF EXISTS t_het_attach_part;
ATTACH TABLE t_het_attach_part FROM '06342_nonexistent_attach_part'
(id UInt64, m Map(String, Int64))
ENGINE = MergeTree
PARTITION BY mapKeys(m)[1]
ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS t_het_attach_ttl;
ATTACH TABLE t_het_attach_ttl FROM '06342_nonexistent_attach_ttl'
(id UInt64, ts DateTime, m Map(String, Int64))
ENGINE = MergeTree
ORDER BY id
TTL ts + INTERVAL 1 SECOND GROUP BY id SET ts = max(ts), m = argMax(map('z', id, 'a', id), id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS t_het_attach_proj;
ATTACH TABLE t_het_attach_proj FROM '06342_nonexistent_attach_proj'
(id UInt64, m Map(String, Int64), PROJECTION p_bad (SELECT id, m ORDER BY id))
ENGINE = MergeTree
ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

SELECT '=== 3. MutateTask Path A (REWRITE PARTS / DELETE / Compact) & Path B (Wide hardlink / patch / ADD COLUMN) ===';

-- 3a. Single-part cold legacy Wide part (serialization_info_version='basic', map_normalize_keys=0)
DROP TABLE IF EXISTS t_mut_path_a_wide;
CREATE TABLE t_mut_path_a_wide (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'basic', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_mut_path_a_wide
SELECT number, 'init',
    mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64(number * 100 + (23 - i)), range(24)), [toInt64(99999)]))
FROM numbers(3);

ALTER TABLE t_mut_path_a_wide MODIFY SETTING serialization_info_version = 'with_types', map_normalize_keys = 1;

-- Path B hardlink: unrelated Wide UPDATE keeps legacy m hardlinked (unsorted, not stamped) and reads cleanly
ALTER TABLE t_mut_path_a_wide UPDATE tag = 'w1' WHERE id = 0 SETTINGS mutations_sync = 1;
SELECT countIf(mapKeys(m)[1] = 'k_23'), min(m['k_00']), max(m['k_23'])
FROM t_mut_path_a_wide SETTINGS optimize_functions_to_subcolumns = 1;

-- Path A: ALTER TABLE REWRITE PARTS normalizes & stamps the single cold part in one step (survives DETACH/ATTACH)
ALTER TABLE t_mut_path_a_wide REWRITE PARTS SETTINGS mutations_sync = 1;
DETACH TABLE t_mut_path_a_wide;
ATTACH TABLE t_mut_path_a_wide;
SELECT countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), countIf(length(m) = 24),
       sum(m['k_00']), sum(m['k_12']), sum(m['k_23']), sum(mapContains(m, 'k_00'))
FROM t_mut_path_a_wide SETTINGS optimize_functions_to_subcolumns = 1;
SELECT countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), countIf(length(m) = 24),
       sum(m['k_00']), sum(m['k_12']), sum(m['k_23']), sum(mapContains(m, 'k_00'))
FROM t_mut_path_a_wide SETTINGS optimize_functions_to_subcolumns = 0;
CHECK TABLE t_mut_path_a_wide SETTINGS check_query_single_value_result = 1;
DROP TABLE t_mut_path_a_wide;

-- 3b. Legacy Compact part (version='basic') + unrelated UPDATE upgrades via Path A (rewrites_all_columns=true)
DROP TABLE IF EXISTS t_mut_path_a_compact;
CREATE TABLE t_mut_path_a_compact (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'basic', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0,
    min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_mut_path_a_compact
SELECT number, 'init',
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64(number * 10 + (23 - i)), range(24)))
FROM numbers(3);

ALTER TABLE t_mut_path_a_compact MODIFY SETTING serialization_info_version = 'with_types', map_normalize_keys = 1;
ALTER TABLE t_mut_path_a_compact UPDATE tag = 'c1' WHERE id = 1 SETTINGS mutations_sync = 1;
DETACH TABLE t_mut_path_a_compact;
ATTACH TABLE t_mut_path_a_compact;
SELECT countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m['k_00']), sum(m['k_23'])
FROM t_mut_path_a_compact SETTINGS optimize_functions_to_subcolumns = 1;
CHECK TABLE t_mut_path_a_compact SETTINGS check_query_single_value_result = 1;
DROP TABLE t_mut_path_a_compact;

-- 3c. Legacy Wide part + ALTER DELETE (Path A) AND single-Map UPDATE m = m (Path B full Map coverage)
DROP TABLE IF EXISTS t_mut_del_upd;
CREATE TABLE t_mut_del_upd (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_mut_del_upd
SELECT number, 'p1',
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64(number * 100 + (23 - i)), range(24)))
FROM numbers(3);

ALTER TABLE t_mut_del_upd MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_mut_del_upd DELETE WHERE id = 2 SETTINGS mutations_sync = 1;
SELECT count(), countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m['k_00']), sum(m['k_23'])
FROM t_mut_del_upd SETTINGS optimize_functions_to_subcolumns = 1;

-- Add a second un-normalized part, switch back on, and rewrite its sole Map column via UPDATE m = m WHERE id = 10
ALTER TABLE t_mut_del_upd MODIFY SETTING map_normalize_keys = 0;
INSERT INTO t_mut_del_upd
SELECT number + 10, 'p2',
    mapFromArrays(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), arrayMap(i -> toInt64((number + 10) * 100 + (23 - i)), range(24)))
FROM numbers(2);
ALTER TABLE t_mut_del_upd MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_mut_del_upd UPDATE m = m WHERE id = 10 SETTINGS mutations_sync = 1;
SELECT countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m['k_00']), sum(m['k_23'])
FROM t_mut_del_upd WHERE id >= 10 SETTINGS optimize_functions_to_subcolumns = 1;
DROP TABLE t_mut_del_upd;

-- 3d. P0 regression: normalized Wide base part + un-normalized lightweight UPDATE patch + unrelated heavy UPDATE
-- Plus ADD COLUMN DEFAULT + unrelated heavy UPDATE must not falsely downgrade or corrupt reads.
DROP TABLE IF EXISTS t_mut_patch_heavy;
CREATE TABLE t_mut_patch_heavy (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_mut_patch_heavy VALUES (1, 'ok', {'b': 2, 'a': 1}), (2, 'ok', {'d': 4, 'c': 3});

ALTER TABLE t_mut_patch_heavy MODIFY SETTING map_normalize_keys = 0;
UPDATE t_mut_patch_heavy
SET m = mapFromArrays(
    arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
    arrayConcat(arrayMap(i -> toInt64(500 + (23 - i)), range(24)), [toInt64(-999)]))
WHERE id = 1
SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_mut_patch_heavy MODIFY SETTING map_normalize_keys = 1;

-- Unrelated heavy UPDATE materializes patched `m` via READ_COLUMN (read_for_patch=true): MUST normalize before write!
ALTER TABLE t_mut_patch_heavy UPDATE tag = 'applied' WHERE id = 2 SETTINGS mutations_sync = 1;
SELECT id, tag, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m['k_00'], m['k_12'], m['k_23'], mapContains(m, 'k_00')
FROM t_mut_patch_heavy ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, tag, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m['k_00'], m['k_12'], m['k_23'], mapContains(m, 'k_00')
FROM t_mut_patch_heavy ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

-- ADD COLUMN DEFAULT + unrelated heavy UPDATE preserves normalized stamp on `m`, while Merge normalizes `m2`
ALTER TABLE t_mut_patch_heavy ADD COLUMN m2 Map(String, Int64) DEFAULT map('z', toInt64(9), 'a', toInt64(1), 'z', toInt64(8));
ALTER TABLE t_mut_patch_heavy UPDATE tag = 'after_add' WHERE id = 1 SETTINGS mutations_sync = 1;
SELECT id, tag, m['k_00'], m2['a'], m2['z'] FROM t_mut_patch_heavy ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
OPTIMIZE TABLE t_mut_patch_heavy FINAL;
SELECT id, mapKeys(m2), m2['a'], m2['z'] FROM t_mut_patch_heavy ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
CHECK TABLE t_mut_patch_heavy SETTINGS check_query_single_value_result = 1;
DROP TABLE t_mut_patch_heavy;

SELECT '=== 4. Column TTL DEFAULT reset normalizes expired Map values during merge ===';

DROP TABLE IF EXISTS t_ttl_map_default;
CREATE TABLE t_ttl_map_default
(
    id UInt64,
    d DateTime,
    m Map(String, Int64) DEFAULT mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64(800 + (23 - i)), range(24)), [toInt64(-1)]))
        TTL d + INTERVAL 1 DAY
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

INSERT INTO t_ttl_map_default (id, d, m) VALUES
    (1, '2000-01-01 00:00:00', {'old': 1}),
    (2, '2099-01-01 00:00:00', {'z': 9, 'a': 1});

OPTIMIZE TABLE t_ttl_map_default FINAL;

SELECT id, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m['k_00'], m['k_12'], m['k_23'], m['a'], mapContains(m, 'k_00')
FROM t_ttl_map_default ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m['k_00'], m['k_12'], m['k_23'], m['a'], mapContains(m, 'k_00')
FROM t_ttl_map_default ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

CHECK TABLE t_ttl_map_default SETTINGS check_query_single_value_result = 1;
DROP TABLE t_ttl_map_default;

SELECT '=== 5. Renamed column with pending un-normalized patch part normalizes on merge ===';

DROP TABLE IF EXISTS t_patch_rename;
CREATE TABLE t_patch_rename (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    apply_patches_on_merge = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

INSERT INTO t_patch_rename VALUES (1, 'p1', {'z': 1, 'a': 2}), (2, 'p1', {'b': 3});

ALTER TABLE t_patch_rename MODIFY SETTING map_normalize_keys = 0;
UPDATE t_patch_rename
SET m = mapFromArrays(
    arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
    arrayConcat(arrayMap(i -> toInt64(900 + (23 - i)), range(24)), [toInt64(-1)]))
WHERE id = 1
SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_patch_rename MODIFY SETTING map_normalize_keys = 1;

ALTER TABLE t_patch_rename RENAME COLUMN m TO new_m SETTINGS alter_sync = 0;
-- First merge with `apply_patches_on_merge = 0`: materializes `new_m` into a normalized merged part
-- while leaving the un-normalized patch part pending under its old physical column name `m`.
INSERT INTO t_patch_rename VALUES (3, 'p2', {'d': 4, 'c': 5});
OPTIMIZE TABLE t_patch_rename FINAL;

-- Second merge with `apply_patches_on_merge = 1`: applies the renamed un-normalized patch part onto
-- an already-normalized part with `new_m`. Must normalize `new_m` before stamping `map_normalize_keys=true`.
ALTER TABLE t_patch_rename MODIFY SETTING apply_patches_on_merge = 1;
INSERT INTO t_patch_rename VALUES (4, 'p3', {'e': 6});
OPTIMIZE TABLE t_patch_rename FINAL;

SELECT id, length(new_m), mapKeys(new_m) = arraySort(arrayDistinct(mapKeys(new_m))),
       new_m['k_00'], new_m['k_12'], new_m['k_23'], mapContains(new_m, 'k_00'), mapContains(new_m, 'k_23')
FROM t_patch_rename ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, length(new_m), mapKeys(new_m) = arraySort(arrayDistinct(mapKeys(new_m))),
       new_m['k_00'], new_m['k_12'], new_m['k_23'], mapContains(new_m, 'k_00'), mapContains(new_m, 'k_23')
FROM t_patch_rename ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
CHECK TABLE t_patch_rename SETTINGS check_query_single_value_result = 1;
DROP TABLE t_patch_rename;

SELECT '=== 6. Partition-key Map min-max index recalculated on row-preserving merge after map_normalize_keys upgrade ===';

DROP TABLE IF EXISTS t_minmax_norm_horiz;
DROP TABLE IF EXISTS t_minmax_norm_vert;

CREATE TABLE t_minmax_norm_horiz
(
    id UInt64,
    m Map(String, Int32),
    v String
)
ENGINE = MergeTree
PARTITION BY m['a']
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1000000,
    vertical_merge_algorithm_min_columns_to_activate = 1000000;

INSERT INTO t_minmax_norm_horiz VALUES (1, map('z', 1, 'a', 2, 'b', 3, 'a', 99), 'p1');
INSERT INTO t_minmax_norm_horiz VALUES (2, map('y', 4, 'a', 2, 'c', 5), 'p2');

ALTER TABLE t_minmax_norm_horiz MODIFY SETTING map_normalize_keys = 1;
OPTIMIZE TABLE t_minmax_norm_horiz FINAL;

SELECT 'horiz_exact', count(), any(id) FROM t_minmax_norm_horiz WHERE m = map('a', 2, 'b', 3, 'z', 1);
SELECT 'horiz_exact2', count(), any(id) FROM t_minmax_norm_horiz WHERE m = map('a', 2, 'c', 5, 'y', 4);
SELECT 'horiz_old_order', count() FROM t_minmax_norm_horiz WHERE m = map('z', 1, 'a', 2, 'b', 3);
CHECK TABLE t_minmax_norm_horiz SETTINGS check_query_single_value_result = 1;

CREATE TABLE t_minmax_norm_vert
(
    id UInt64,
    m Map(String, Int32),
    v1 String,
    v2 String
)
ENGINE = MergeTree
PARTITION BY m['a']
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1;

INSERT INTO t_minmax_norm_vert VALUES (1, map('z', 1, 'a', 2, 'b', 3, 'a', 99), 'p1', 'x1');
INSERT INTO t_minmax_norm_vert VALUES (2, map('y', 4, 'a', 2, 'c', 5), 'p2', 'x2');

ALTER TABLE t_minmax_norm_vert MODIFY SETTING map_normalize_keys = 1;
OPTIMIZE TABLE t_minmax_norm_vert FINAL;

SELECT 'vert_exact', count(), any(id) FROM t_minmax_norm_vert WHERE m = map('a', 2, 'b', 3, 'z', 1);
SELECT 'vert_exact2', count(), any(id) FROM t_minmax_norm_vert WHERE m = map('a', 2, 'c', 5, 'y', 4);
SELECT 'vert_old_order', count() FROM t_minmax_norm_vert WHERE m = map('z', 1, 'a', 2, 'b', 3);
CHECK TABLE t_minmax_norm_vert SETTINGS check_query_single_value_result = 1;

DROP TABLE t_minmax_norm_horiz;
DROP TABLE t_minmax_norm_vert;

SELECT 'OK';
