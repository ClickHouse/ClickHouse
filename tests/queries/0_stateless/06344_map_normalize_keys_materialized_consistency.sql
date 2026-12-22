-- Tags: no-replicated-database

-- Normalization consistency for MATERIALIZED/DEFAULT columns, primary keys over nested Maps,
-- V2 patch parts over Map subcolumn sorting keys, key-type conversions, and column TTL resets.

SET enable_analyzer = 1;

SELECT '=== 1. Full mutation on table ordered by nested Map / Array(Map) preserves primary key consistency ===';

DROP TABLE IF EXISTS t_mut_nested_map_pk;
DROP TABLE IF EXISTS t_mut_arr_map_pk;

CREATE TABLE t_mut_nested_map_pk
(
    id UInt64,
    m Map(String, Map(String, UInt64))
)
ENGINE = MergeTree ORDER BY m['k']
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_mut_nested_map_pk VALUES
    (1, {'k': {'z': 1, 'a': 2, 'b': 3}}),
    (2, {'k': {'z': 4, 'a': 5, 'b': 6}});

ALTER TABLE t_mut_nested_map_pk DELETE WHERE id = 2 SETTINGS mutations_sync = 2;

SELECT 'nested_map_pk_scan', countIf(m['k'] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3)))
FROM t_mut_nested_map_pk;
SELECT 'nested_map_pk_where', count()
FROM t_mut_nested_map_pk
WHERE m['k'] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3));

CREATE TABLE t_mut_arr_map_pk
(
    id UInt64,
    a Array(Map(String, UInt64))
)
ENGINE = MergeTree ORDER BY a[1]
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

INSERT INTO t_mut_arr_map_pk VALUES
    (1, [{'z': 1, 'a': 2, 'b': 3}]),
    (2, [{'z': 4, 'a': 5, 'b': 6}]);

ALTER TABLE t_mut_arr_map_pk DELETE WHERE id = 2 SETTINGS mutations_sync = 2;

SELECT 'arr_map_pk_scan', countIf(a[1] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3)))
FROM t_mut_arr_map_pk;
SELECT 'arr_map_pk_where', count()
FROM t_mut_arr_map_pk
WHERE a[1] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3));

DROP TABLE t_mut_nested_map_pk;
DROP TABLE t_mut_arr_map_pk;

DROP TABLE IF EXISTS t_agg_nested_map_pk;
CREATE TABLE t_agg_nested_map_pk
(
    m Map(String, Map(String, UInt64)),
    v SimpleAggregateFunction(sumMap, Map(String, UInt64))
)
ENGINE = AggregatingMergeTree ORDER BY m['k']
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_agg_nested_map_pk;
INSERT INTO t_agg_nested_map_pk VALUES ({'k': {'z': 1, 'a': 2, 'b': 3}}, {'b': 1, 'a': 10});
INSERT INTO t_agg_nested_map_pk VALUES ({'k': {'z': 1, 'a': 2, 'b': 3}}, {'a': 2, 'c': 5});
SYSTEM START MERGES t_agg_nested_map_pk;
OPTIMIZE TABLE t_agg_nested_map_pk FINAL SETTINGS optimize_skip_merged_partitions = 0;

SELECT 'agg_nested_map_pk_scan', countIf(m['k'] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3))), any(v)
FROM t_agg_nested_map_pk;
SELECT 'agg_nested_map_pk_where', count(), any(v)
FROM t_agg_nested_map_pk
WHERE m['k'] = map('z', toUInt64(1), 'a', toUInt64(2), 'b', toUInt64(3));

DROP TABLE t_agg_nested_map_pk;

SELECT '=== 2. INSERT into map_normalize_keys table normalizes Map before MATERIALIZED/DEFAULT expressions ===';

DROP TABLE IF EXISTS t_norm_mat;
CREATE TABLE t_norm_mat
(
    id UInt64,
    m Map(String, UInt64),
    n UInt64 MATERIALIZED length(m),
    d UInt64 DEFAULT length(m),
    m2 Map(String, UInt64) DEFAULT map('z', 1, 'a', 2, 'a', 99),
    n2 UInt64 MATERIALIZED length(m2)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_norm_mat (id, m) VALUES (1, {'a': 1, 'a': 2}), (2, {'b': 3, 'a': 4, 'b': 5});
SELECT 'before_mat', id, m, n, d, length(m), m2, n2, length(m2) FROM t_norm_mat ORDER BY id;

ALTER TABLE t_norm_mat MATERIALIZE COLUMN n, MATERIALIZE COLUMN n2 SETTINGS mutations_sync = 2;
SELECT 'after_mat', id, m, n, d, length(m), m2, n2, length(m2) FROM t_norm_mat ORDER BY id;

DROP TABLE t_norm_mat;

SELECT '=== 3. V2 lightweight UPDATE patch part when ORDER BY reads Map subcolumns (m.keys / m.values / m.key_k) ===';

DROP TABLE IF EXISTS t_patch_map_keys_pk;
DROP TABLE IF EXISTS t_patch_map_keyk_pk;

CREATE TABLE t_patch_map_keys_pk (id UInt64, m Map(String, UInt64), v UInt64)
ENGINE = MergeTree ORDER BY m.keys
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2';

INSERT INTO t_patch_map_keys_pk VALUES (1, {'z': 1, 'a': 2}, 0);
SYSTEM STOP MERGES t_patch_map_keys_pk;
UPDATE t_patch_map_keys_pk SET v = 9 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
SELECT 'patch_keys_before_merge', v FROM t_patch_map_keys_pk;
SYSTEM START MERGES t_patch_map_keys_pk;
OPTIMIZE TABLE t_patch_map_keys_pk FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'patch_keys_after_merge', v FROM t_patch_map_keys_pk;

CREATE TABLE t_patch_map_keyk_pk (id UInt64, m Map(String, UInt64), v UInt64)
ENGINE = MergeTree ORDER BY m.key_a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2',
    serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_patch_map_keyk_pk VALUES (1, {'z': 1, 'a': 2}, 0);
SYSTEM STOP MERGES t_patch_map_keyk_pk;
UPDATE t_patch_map_keyk_pk SET v = 11 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
SELECT 'patch_keyk_before_merge', v FROM t_patch_map_keyk_pk;
SYSTEM START MERGES t_patch_map_keyk_pk;
OPTIMIZE TABLE t_patch_map_keyk_pk FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'patch_keyk_after_merge', v FROM t_patch_map_keyk_pk;

DROP TABLE t_patch_map_keys_pk;
DROP TABLE t_patch_map_keyk_pk;

DROP TABLE IF EXISTS t_patch_nested_map_pk;
CREATE TABLE t_patch_nested_map_pk
(
    id UInt64,
    m Map(String, Map(String, UInt64)),
    v UInt64
)
ENGINE = MergeTree ORDER BY m.key_k
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    patch_parts_version = 'v2';

INSERT INTO t_patch_nested_map_pk VALUES (1, {'k': {'z': 1, 'a': 2}}, 0);
SYSTEM STOP MERGES t_patch_nested_map_pk;
UPDATE t_patch_nested_map_pk SET v = 9 WHERE id = 1 SETTINGS enable_lightweight_update = 1;
SELECT 'patch_nested_before_merge', v FROM t_patch_nested_map_pk;
SYSTEM START MERGES t_patch_nested_map_pk;
OPTIMIZE TABLE t_patch_nested_map_pk FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'patch_nested_after_merge', v FROM t_patch_nested_map_pk;

DROP TABLE t_patch_nested_map_pk;

SELECT '=== 4. Unmaterialized ADD COLUMN DEFAULT Map + dependent MATERIALIZED normalizes before merge ===';

DROP TABLE IF EXISTS t_added_mat;
CREATE TABLE t_added_mat (id UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_added_mat VALUES (1);
ALTER TABLE t_added_mat
    ADD COLUMN m Map(String, UInt64) DEFAULT map('z', 1, 'a', 2, 'a', 99),
    ADD COLUMN n UInt64 MATERIALIZED length(m);

SELECT 'before_merge', m, n, length(m) FROM t_added_mat;
OPTIMIZE TABLE t_added_mat FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'after_merge', m, n, length(m) FROM t_added_mat;
ALTER TABLE t_added_mat MATERIALIZE COLUMN n SETTINGS mutations_sync = 2;
SELECT 'after_remat', m, n, length(m) FROM t_added_mat;
DROP TABLE t_added_mat;

DROP TABLE IF EXISTS t_enable_with_mat;
CREATE TABLE t_enable_with_mat (id UInt64, m Map(String, UInt64), n UInt64 MATERIALIZED length(m))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 0;
INSERT INTO t_enable_with_mat (id, m) VALUES (1, {'a': 1, 'a': 2});
ALTER TABLE t_enable_with_mat MODIFY SETTING map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }
DROP TABLE t_enable_with_mat;

SELECT '=== 5. Legacy un-normalized part + enable map_normalize_keys + ADD COLUMN MATERIALIZED (map and subcolumns) ===';

DROP TABLE IF EXISTS t_legacy_then_mat;
CREATE TABLE t_legacy_then_mat (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 0;

INSERT INTO t_legacy_then_mat VALUES (1, {'b': 10, 'a': 1, 'a': 2});
ALTER TABLE t_legacy_then_mat MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_legacy_then_mat
    ADD COLUMN n UInt64 MATERIALIZED length(m),
    ADD COLUMN n_keys UInt64 MATERIALIZED length(m.keys),
    ADD COLUMN n_vals UInt64 MATERIALIZED length(m.values),
    ADD COLUMN n_size0 UInt64 MATERIALIZED m.size0,
    ADD COLUMN v_sorted Array(UInt64) MATERIALIZED m.values;

SELECT 'legacy_only_mat', n, n_keys, n_vals, n_size0, v_sorted FROM t_legacy_then_mat;
SELECT 'legacy_subcol_and_mat', m.keys, n_keys, n_vals, n_size0, v_sorted FROM t_legacy_then_mat;
SELECT 'legacy_prewhere_subcol', n_keys, v_sorted FROM t_legacy_then_mat PREWHERE length(m.keys) > 0;
SELECT 'legacy_before_merge', id, m, n, n_keys, n_vals, n_size0, v_sorted FROM t_legacy_then_mat;
OPTIMIZE TABLE t_legacy_then_mat FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'legacy_after_merge', id, m, n, n_keys, n_vals, n_size0, v_sorted, length(m.keys) FROM t_legacy_then_mat;
ALTER TABLE t_legacy_then_mat MATERIALIZE COLUMN n_keys SETTINGS mutations_sync = 2;
SELECT 'legacy_after_remat', id, m, n, n_keys, length(m.keys) FROM t_legacy_then_mat;
DROP TABLE t_legacy_then_mat;

-- MATERIALIZE COLUMN directly on un-normalized legacy parts (both Compact and Wide) BEFORE merge
DROP TABLE IF EXISTS t_legacy_mat_compact;
CREATE TABLE t_legacy_mat_compact (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 0, min_bytes_for_wide_part = 10000000;
INSERT INTO t_legacy_mat_compact VALUES (1, {'b': 10, 'a': 1, 'a': 2});
ALTER TABLE t_legacy_mat_compact MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_legacy_mat_compact ADD COLUMN n_keys UInt64 MATERIALIZED length(m.keys);
ALTER TABLE t_legacy_mat_compact MATERIALIZE COLUMN n_keys SETTINGS mutations_sync = 2;
SELECT 'legacy_mat_compact_before_merge', m, n_keys, length(m.keys) FROM t_legacy_mat_compact;
OPTIMIZE TABLE t_legacy_mat_compact FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'legacy_mat_compact_after_merge', m, n_keys, length(m.keys) FROM t_legacy_mat_compact;
DROP TABLE t_legacy_mat_compact;

DROP TABLE IF EXISTS t_legacy_mat_wide;
CREATE TABLE t_legacy_mat_wide (id UInt64, m Map(String, UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic', map_normalize_keys = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    min_bytes_for_full_part_storage_on_object_storage = 0;
INSERT INTO t_legacy_mat_wide VALUES (1, {'b': 10, 'a': 1, 'a': 2});
ALTER TABLE t_legacy_mat_wide MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_legacy_mat_wide ADD COLUMN n_keys UInt64 MATERIALIZED length(m.keys);
ALTER TABLE t_legacy_mat_wide MATERIALIZE COLUMN n_keys SETTINGS mutations_sync = 2;
SELECT 'legacy_mat_wide_before_merge', m, n_keys FROM t_legacy_mat_wide;
OPTIMIZE TABLE t_legacy_mat_wide FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'legacy_mat_wide_after_merge', m, n_keys, length(m.keys) FROM t_legacy_mat_wide;
DROP TABLE t_legacy_mat_wide;

SELECT '=== 6. Key-type conversion & column TTL reset keep dependent MATERIALIZED columns consistent ===';

-- 6a. MODIFY COLUMN key-type conversion that collapses keys ('01' and '1' -> 1) via mutation
-- (mutations_sync = 2) AND via merge (mutations_sync = 0 + OPTIMIZE FINAL) must recompute
-- dependent MATERIALIZED column `n` (and any skip index over `m[k]`-based materialized column)
-- so `n` matches `length(m)`.
DROP TABLE IF EXISTS t_keyconv_mat_mut;
CREATE TABLE t_keyconv_mat_mut
(
    id UInt64,
    m Map(String, UInt64),
    n UInt64 MATERIALIZED length(m),
    v1 UInt64 MATERIALIZED m['1'],
    INDEX idx_v1 v1 TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_keyconv_mat_mut (id, m) VALUES (1, {'01': 10, '1': 20, '2': 30});
SELECT 'keyconv_mut_before', id, m, n, length(m), v1 FROM t_keyconv_mat_mut;
ALTER TABLE t_keyconv_mat_mut MODIFY COLUMN m Map(UInt64, UInt64), MODIFY COLUMN v1 UInt64 MATERIALIZED m[1] SETTINGS mutations_sync = 2;
SELECT 'keyconv_mut_after', id, m, n, length(m), v1 FROM t_keyconv_mat_mut WHERE v1 = 10;
DROP TABLE t_keyconv_mat_mut;

DROP TABLE IF EXISTS t_keyconv_mat_merge;
CREATE TABLE t_keyconv_mat_merge
(
    id UInt64,
    m Map(String, UInt64),
    n UInt64 MATERIALIZED length(m)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP MERGES t_keyconv_mat_merge;
INSERT INTO t_keyconv_mat_merge (id, m) VALUES (1, {'01': 10, '1': 20, '2': 30});
ALTER TABLE t_keyconv_mat_merge MODIFY COLUMN m Map(UInt64, UInt64) SETTINGS alter_sync = 0, mutations_sync = 0;
SYSTEM START MERGES t_keyconv_mat_merge;
OPTIMIZE TABLE t_keyconv_mat_merge FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'keyconv_merge_after', id, m, n, length(m) FROM t_keyconv_mat_merge WHERE n = 2;
DROP TABLE t_keyconv_mat_merge;

-- 6b. Column TTL reset on a Map with an un-normalized DEFAULT expression must normalize `m`
-- BEFORE recomputing dependent MATERIALIZED column `n` (both in merge TTL and MATERIALIZE TTL).
DROP TABLE IF EXISTS t_ttl_map_mat;
CREATE TABLE t_ttl_map_mat
(
    id UInt64,
    d DateTime,
    m Map(String, UInt64) DEFAULT map('b', 10, 'a', 1, 'a', 2) TTL d + INTERVAL 1 SECOND,
    n UInt64 MATERIALIZED length(m)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_ttl_map_mat (id, d, m) VALUES (1, '2020-01-01 00:00:00', {'x': 1, 'y': 2, 'z': 3});
OPTIMIZE TABLE t_ttl_map_mat FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'ttl_merge_mat', id, m, n, length(m) FROM t_ttl_map_mat;
DROP TABLE t_ttl_map_mat;

DROP TABLE IF EXISTS t_ttl_map_mat_mut;
CREATE TABLE t_ttl_map_mat_mut
(
    id UInt64,
    d DateTime,
    m Map(String, UInt64) DEFAULT map('b', 10, 'a', 1, 'a', 2) TTL d + INTERVAL 1 SECOND,
    n UInt64 MATERIALIZED length(m)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_ttl_map_mat_mut (id, d, m) VALUES (1, '2020-01-01 00:00:00', {'x': 1, 'y': 2, 'z': 3});
ALTER TABLE t_ttl_map_mat_mut MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'ttl_mut_mat', id, m, n, length(m) FROM t_ttl_map_mat_mut;
DROP TABLE t_ttl_map_mat_mut;

-- 6c. Legacy un-normalized part with MATERIALIZED column `n` added after enabling
-- `map_normalize_keys` + merge: `n` stays consistent with normalized `m` across merge.
DROP TABLE IF EXISTS t_legacy_mat_merge;
CREATE TABLE t_legacy_mat_merge
(
    id UInt64,
    m Map(String, UInt64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_legacy_mat_merge (id, m) VALUES (1, {'b': 10, 'a': 1, 'a': 2});
ALTER TABLE t_legacy_mat_merge MODIFY SETTING map_normalize_keys = 1;
ALTER TABLE t_legacy_mat_merge ADD COLUMN n UInt64 MATERIALIZED length(m);
OPTIMIZE TABLE t_legacy_mat_merge FINAL SETTINGS optimize_skip_merged_partitions = 0;
SELECT 'legacy_existing_mat_merge', id, m, n, length(m) FROM t_legacy_mat_merge;
DROP TABLE t_legacy_mat_merge;

-- 6d. CLEAR COLUMN on a Map with an un-normalized DEFAULT expression + dependent MATERIALIZED column.
DROP TABLE IF EXISTS t_clear_map_mat;
CREATE TABLE t_clear_map_mat
(
    id UInt64,
    m Map(String, UInt64) DEFAULT map('b', 10, 'a', 1, 'a', 2),
    n UInt64 MATERIALIZED length(m)
)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_clear_map_mat (id, m) VALUES (1, {'x': 1, 'y': 2, 'z': 3});
ALTER TABLE t_clear_map_mat CLEAR COLUMN m SETTINGS mutations_sync = 2;
SELECT 'clear_map_mat', id, m, n, length(m) FROM t_clear_map_mat;
DROP TABLE t_clear_map_mat;

SELECT 'OK';
