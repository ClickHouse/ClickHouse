SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET use_query_condition_cache = 0;
SET mutations_sync = 2;

SELECT '=== 1. Legacy un-normalized + new normalized mixed parts & horizontal/vertical merge ===';

DROP TABLE IF EXISTS t_lifecycle;
CREATE TABLE t_lifecycle (id UInt64, pad String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1;

SYSTEM STOP MERGES t_lifecycle;
-- Part 1: legacy un-normalized (24 reverse-ordered keys + duplicate)
INSERT INTO t_lifecycle
SELECT number, 'legacy',
    mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64(number * 100 + (23 - i)), range(24)), [toInt64(-999)]))
FROM numbers(4);

ALTER TABLE t_lifecycle MODIFY SETTING map_normalize_keys = 1;

-- Part 2: new normalized part
INSERT INTO t_lifecycle
SELECT number + 10, 'norm',
    mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64((number + 10) * 100 + (23 - i)), range(24)), [toInt64(-999)]))
FROM numbers(4);

-- Mixed-part direct key subcolumn reads match whole-map reads even before merge.
SELECT count(), sum(m.key_k_00), sum(m.key_k_12), sum(m.key_k_23) FROM t_lifecycle;
SELECT count(), sum(m['k_00']), sum(m['k_12']), sum(m['k_23']) FROM t_lifecycle;

-- Vertical merge normalizes legacy Part 1 and stamps `map_normalize_keys = true`.
SYSTEM START MERGES t_lifecycle;
OPTIMIZE TABLE t_lifecycle FINAL;

SELECT count(), countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m.key_k_00), sum(m.key_k_12), sum(m.key_k_23)
FROM t_lifecycle;
SELECT count(), sum(m['k_00']), sum(m['k_12']), sum(m['k_23'])
FROM t_lifecycle;
DROP TABLE t_lifecycle;

SELECT '=== 2. ADD COLUMN DEFAULT & key-type evolution Map(Int64, String) -> Map(String, String) ===';

DROP TABLE IF EXISTS t_evolve;
CREATE TABLE t_evolve (id UInt64, mi Map(Int64, String))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_evolve VALUES (1, {20: 'twenty', 2: 'two', 9: 'nine'});
ALTER TABLE t_evolve ADD COLUMN m2 Map(String, Int64) DEFAULT map('z', toInt64(9), 'a', toInt64(1), 'z', toInt64(8));
ALTER TABLE t_evolve MODIFY COLUMN mi Map(String, String) SETTINGS alter_sync = 0;

-- Pre-merge read uses linear scan on unmaterialized default and cross-type part column.
SELECT id, m2['a'], m2['z'], mi['2'], mi['20'] FROM t_evolve SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, m2['a'], m2['z'], mi['2'], mi['20'] FROM t_evolve SETTINGS optimize_functions_to_subcolumns = 0;

INSERT INTO t_evolve VALUES (2, {'b': 'B', 'a': 'A'}, {'d': 4, 'c': 3});
OPTIMIZE TABLE t_evolve FINAL;
SELECT id, mapKeys(mi), mi['2'], mi['20'], mapKeys(m2), m2['a'], m2['z'] FROM t_evolve ORDER BY id;
DROP TABLE t_evolve;

SELECT '=== 3. Renamed column with pending un-normalized lightweight UPDATE patch part ===';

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
INSERT INTO t_patch_rename VALUES (3, 'p2', {'d': 4, 'c': 5});
OPTIMIZE TABLE t_patch_rename FINAL;

-- Pre-merge read while un-normalized lightweight UPDATE patch is still pending must match subcolumn vs whole-map reads.
SELECT id, new_m.key_k_00, new_m.key_k_12, new_m.key_k_23 FROM t_patch_rename ORDER BY id;
SELECT id, new_m['k_00'], new_m['k_12'], new_m['k_23'] FROM t_patch_rename ORDER BY id;

ALTER TABLE t_patch_rename MODIFY SETTING apply_patches_on_merge = 1;
INSERT INTO t_patch_rename VALUES (4, 'p3', {'e': 6});
OPTIMIZE TABLE t_patch_rename FINAL;

SELECT id, length(new_m), mapKeys(new_m) = arraySort(arrayDistinct(mapKeys(new_m))), new_m.key_k_00, new_m.key_k_12, new_m.key_k_23
FROM t_patch_rename ORDER BY id;
SELECT id, length(new_m), mapKeys(new_m) = arraySort(arrayDistinct(mapKeys(new_m))), new_m['k_00'], new_m['k_12'], new_m['k_23']
FROM t_patch_rename ORDER BY id;
DROP TABLE t_patch_rename;

SELECT '=== 4. MutateTask Path A (REWRITE PARTS) & Path B (Wide hardlink preserves un-normalized stamp) ===';

DROP TABLE IF EXISTS t_mut;
CREATE TABLE t_mut (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO t_mut
SELECT number, 'raw',
    mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64(number * 100 + (23 - i)), range(24)), [toInt64(-1)]))
FROM numbers(3);

ALTER TABLE t_mut MODIFY SETTING map_normalize_keys = 1;

-- Path B: Wide partial mutation touching only `tag` hardlinks un-normalized `m` -> must NOT assume sorted keys!
ALTER TABLE t_mut UPDATE tag = 'hardlinked' WHERE id = 0;
SELECT count(), countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m.key_k_00), sum(m.key_k_23)
FROM t_mut;
SELECT count(), sum(m['k_00']), sum(m['k_23'])
FROM t_mut;

-- Path A: DELETE matching a row rewrites all columns -> normalizes `m` and stamps `map_normalize_keys = true`.
ALTER TABLE t_mut DELETE WHERE id = 2;
SELECT count(), countIf(mapKeys(m) = arraySort(arrayDistinct(mapKeys(m)))), sum(m.key_k_00), sum(m.key_k_23)
FROM t_mut;
DROP TABLE t_mut;

-- Path B (part 2): normalized Wide part + un-normalized lightweight UPDATE patch + unrelated heavy UPDATE
-- must normalize patched `m` before writing!
DROP TABLE IF EXISTS t_mut_patch;
CREATE TABLE t_mut_patch (id UInt64, tag String, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1;

INSERT INTO t_mut_patch VALUES (1, 'ok', {'b': 2, 'a': 1}), (2, 'ok', {'d': 4, 'c': 3});
ALTER TABLE t_mut_patch MODIFY SETTING map_normalize_keys = 0;
UPDATE t_mut_patch
SET m = mapFromArrays(
    arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
    arrayConcat(arrayMap(i -> toInt64(500 + (23 - i)), range(24)), [toInt64(-999)]))
WHERE id = 1
SETTINGS enable_lightweight_update = 1;
ALTER TABLE t_mut_patch MODIFY SETTING map_normalize_keys = 1;

ALTER TABLE t_mut_patch UPDATE tag = 'applied' WHERE id = 2;
SELECT id, tag, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m.key_k_00, m.key_k_12, m.key_k_23
FROM t_mut_patch ORDER BY id;
SELECT id, tag, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m['k_00'], m['k_12'], m['k_23']
FROM t_mut_patch ORDER BY id;
DROP TABLE t_mut_patch;

-- Path B (part 3): Hardlinked SPARSE column & Tuple(Map) must never lose SPARSE kind or leak map_normalize_keys!
DROP TABLE IF EXISTS t_mut_sparse_tuple;
CREATE TABLE t_mut_sparse_tuple (id UInt64, x UInt64, y UInt64, tup Tuple(a UInt64, m Map(String, Int64)))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    ratio_of_defaults_for_sparse_serialization = 0.5,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO t_mut_sparse_tuple
SELECT number, 0, number, (0, map('z', toInt64(1), 'a', toInt64(2))) FROM numbers(100);

ALTER TABLE t_mut_sparse_tuple MODIFY SETTING ratio_of_defaults_for_sparse_serialization = 1.0, map_normalize_keys = 1;
ALTER TABLE t_mut_sparse_tuple UPDATE y = y + 1 WHERE 1;
SELECT count(), sum(x), sum(y), sum(tup.a), sum(tup.m.key_a), sum(tup.m['a']) FROM t_mut_sparse_tuple;
ALTER TABLE t_mut_sparse_tuple UPDATE tup = tup WHERE 1;
SELECT count(), sum(tup.m.key_a), sum(tup.m.key_z) FROM t_mut_sparse_tuple;
DROP TABLE t_mut_sparse_tuple;

-- Path B (part 4): Partial mutation (`MATERIALIZE COLUMN n`) normalizes rewritten `n` even when legacy `m` is hardlinked,
-- and `UPDATE n = ...` normalizes both `n` and `m`.
DROP TABLE IF EXISTS t_mut_partial_two_maps;
CREATE TABLE t_mut_partial_two_maps (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 0,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO t_mut_partial_two_maps VALUES (1, {'z': 1, 'a': 2});
ALTER TABLE t_mut_partial_two_maps MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_mut_partial_two_maps ADD COLUMN n Map(String, Int64) DEFAULT map('z', toInt64(10), 'a', toInt64(20), 'z', toInt64(30));
ALTER TABLE t_mut_partial_two_maps MATERIALIZE COLUMN n;
SELECT m, m.key_a, m.key_z, n, length(n), n.key_a, n.key_z FROM t_mut_partial_two_maps;
SELECT m, m['a'], m['z'], n, length(n), n['a'], n['z'] FROM t_mut_partial_two_maps;
ALTER TABLE t_mut_partial_two_maps UPDATE n = map('y', toInt64(5), 'b', toInt64(6), 'y', toInt64(9)) WHERE 1;
SELECT m, n, length(n), n.key_b, n.key_y FROM t_mut_partial_two_maps;
DROP TABLE t_mut_partial_two_maps;

SELECT '=== 5. Column TTL DEFAULT reset normalizes expired Map on merge ===';

DROP TABLE IF EXISTS t_ttl;
CREATE TABLE t_ttl
(
    id UInt64,
    d DateTime,
    m Map(String, Int64) DEFAULT mapFromArrays(
        arrayConcat(arrayMap(i -> concat('k_', leftPad(toString(23 - i), 2, '0')), range(24)), ['k_23']),
        arrayConcat(arrayMap(i -> toInt64(800 + (23 - i)), range(24)), [toInt64(-1)]))
        TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1, min_bytes_for_wide_part = 0;

INSERT INTO t_ttl VALUES (1, '2000-01-01 00:00:00', {'old': 1}), (2, '2099-01-01 00:00:00', {'z': 9, 'a': 1});
OPTIMIZE TABLE t_ttl FINAL;
SELECT id, length(m), mapKeys(m) = arraySort(arrayDistinct(mapKeys(m))), m.key_k_00, m.key_k_23, m.key_a
FROM t_ttl ORDER BY id;
DROP TABLE t_ttl;

SELECT '=== 6. DDL guardrails ===';

SELECT tier FROM system.merge_tree_settings WHERE name = 'map_normalize_keys';

-- 6a. Requires serialization_info_version = 'with_types'
CREATE TABLE t_ddl_bad_ver (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'basic', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- 6b. Any DDL clause reference to normalized `Map` columns (direct, key lookup, subcolumn, ALIAS, or wildcard/COLUMNS) is rejected on CREATE
CREATE TABLE t_ddl_bad_ord (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY m
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_ord_elem (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY (id, m['k'])
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_part (id UInt64, m Map(String, Int64))
ENGINE = MergeTree PARTITION BY toString(m) ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_idx (id UInt64, m Map(String, Int64), INDEX i m['k'] TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_idx_subcol (id UInt64, m Map(String, Int64), INDEX i m.key_k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_alias (id UInt64, m Map(String, Int64), a Map(String, Int64) ALIAS m, INDEX i mapContains(a, 'k') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_proj1 (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id, m ORDER BY id))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_proj2 (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id, map(toString(id), 1), count() GROUP BY id, map(toString(id), 1)))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_proj_elem (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id, m['k'] ORDER BY id))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_mat (id UInt64, m Map(String, Int64), mk Int64 MATERIALIZED m['k'])
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_def (id UInt64, m Map(String, Int64), mk Array(String) DEFAULT mapKeys(m))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_eph (id UInt64, m Map(String, Int64), mk Array(String) EPHEMERAL mapKeys(m))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_proj_set (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id ORDER BY id) WITH SETTINGS (serialization_info_version = 'basic'))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_proj_indep (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id ORDER BY id) WITH SETTINGS (map_normalize_keys = 1))
ENGINE = MergeTree ORDER BY id; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_ttl (id UInt64, d DateTime, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
TTL d + INTERVAL 1 DAY DELETE WHERE mapContains(m, 'expired')
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_constraint (id UInt64, m Map(String, Int64), CONSTRAINT c CHECK mapContains(m, 'req'))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_columns_matcher (id UInt64, m Map(String, Int64), CONSTRAINT c CHECK length(COLUMNS('^m$')) = 3)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_ddl_bad_asterisk (id UInt64, m Map(String, Int64), CONSTRAINT c CHECK sipHash64(*) != 0)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- 6c. Non-referencing DDL clauses, query-time ALIAS, and non-eligible Map types are ALLOWED; ALTER downgrade/bad index is rejected.
DROP TABLE IF EXISTS t_ddl_ok;
CREATE TABLE t_ddl_ok
(
    id UInt64,
    d DateTime,
    m Map(String, Int64),
    a Map(String, Int64) ALIAS m,
    mi Map(Int64, String),
    tup Tuple(m Map(String, Int64)),
    INDEX idx_mi mi[1] TYPE bloom_filter GRANULARITY 1,
    PROJECTION p_cnt (SELECT id, count(*) GROUP BY id),
    CONSTRAINT c_ok CHECK id > 0
)
ENGINE = MergeTree
ORDER BY (id, mi, tup)
TTL d + INTERVAL 1 DAY DELETE
SETTINGS serialization_info_version = 'with_missing_columns', map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 1;

ALTER TABLE t_ddl_ok MODIFY SETTING serialization_info_version = 'basic'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_ddl_ok ADD INDEX idx_bad m['k'] TYPE minmax GRANULARITY 1; -- { serverError BAD_ARGUMENTS }

INSERT INTO t_ddl_ok (id, d, m, mi, tup) VALUES (1, '2099-01-01 00:00:00', {'z': 2, 'k': 5, 'a': 1}, {2: 'b', 1: 'a'}, ({'z': 1, 'a': 2},));
SELECT id, mapKeys(m), m['k'], a['k'], mapKeys(mi), mapKeys(tup.m) FROM t_ddl_ok;
DROP TABLE t_ddl_ok;

-- 6d. Enabling map_normalize_keys on existing table with DDL reference to m is rejected on ALTER.
DROP TABLE IF EXISTS t_ddl_alter;
CREATE TABLE t_ddl_alter (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY (id, m['k'])
SETTINGS serialization_info_version = 'with_types';
ALTER TABLE t_ddl_alter MODIFY SETTING map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_ddl_alter;

SELECT 'OK';
