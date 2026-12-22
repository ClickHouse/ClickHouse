-- Phase 1 hardening regression suite covering:
-- 1. DDL guardrails (dotted Tuple siblings, 3-arg tupleElement, projection validation, invariant has(m.keys, k), negative tupleElement index)
-- 2. Keys-only `exists_<k>` reads on `basic` & `with_buckets` parts, SubstreamsCache sharing in both column orders, and Sparse Map fallback
-- 3. Cross-type `ALTER MODIFY COLUMN` + lightweight `UPDATE` patch parts on Wide and Compact parts (no TYPE_MISMATCH, correct default value)
-- 4. Analyzer/Planner anti-double-read (dynamic+literal key, full Tuple + leaf key), Array(Tuple) shadowing, Merge/Buffer/MV/Distributed+additional_table_filters.

SET enable_analyzer = 1;
SET optimize_functions_to_subcolumns = 1;
SET allow_experimental_lightweight_update = 1;
SET mutations_sync = 1;

SELECT '--- 1. DDL guardrails ---';

-- Dotted sibling ambiguity: `Tuple(a UInt64, `a.m` Map(String, Int64))` must be rejected (fail closed).
CREATE TABLE t_ddl_dotted_bad (id UInt64, t Tuple(a UInt64, `a.m` Map(String, Int64)))
ENGINE = MergeTree ORDER BY `t.a.m`
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- 3-argument tupleElement with non-invariant fallback must be rejected.
CREATE TABLE t_ddl_te3_bad (id UInt64, t Tuple(a UInt64), m Map(String, Int64))
ENGINE = MergeTree ORDER BY tupleElement(t, 'a', length(m))
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- Aggregate projection physically storing a derived `Map(String, Int64)` key column must be rejected.
CREATE TABLE t_ddl_proj_derived_map (id UInt64, m Map(String, Int64), PROJECTION p (SELECT map('k', toInt64(id)) AS dm, count() GROUP BY dm))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- Projection overriding `serialization_info_version = 'basic'` while inheriting `map_normalize_keys` must be rejected.
CREATE TABLE t_ddl_proj_ser_bad (id UInt64, m Map(String, Int64), PROJECTION p (SELECT id ORDER BY id) WITH SETTINGS (serialization_info_version = 'basic'))
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

-- Safe dotted non-Map sibling, invariant `has(m.keys, 'k')`, `has(mapKeys(m), 'k')`, and negative `tupleElement(t, -1)['k']` are allowed.
CREATE TABLE t_ddl_allowed
(
    id UInt64,
    t Tuple(`a.b` UInt64, m Map(String, Int64)),
    m Map(String, Int64),
    INDEX idx_has_keys has(m.keys, 'a') TYPE minmax GRANULARITY 1,
    INDEX idx_has_mapkeys has(mapKeys(m), 'b') TYPE minmax GRANULARITY 1,
    CONSTRAINT c_has CHECK has(m.keys, 'a') OR has(mapKeys(m), 'b') OR id >= 0
)
ENGINE = MergeTree
PARTITION BY has(m.keys, 'a')
ORDER BY (`t.a.b`, tupleElement(t, -1)['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;

INSERT INTO t_ddl_allowed VALUES (1, (10, {'k': 5, 'z': 1}), {'b': 2, 'a': 1, 'a': 9});
DETACH TABLE t_ddl_allowed;
ATTACH TABLE t_ddl_allowed;
SELECT id, t.`a.b`, t.m, m FROM t_ddl_allowed ORDER BY id;
DROP TABLE t_ddl_allowed;

SELECT '--- 2. Keys-only exists_<k>, SubstreamsCache reuse, and Sparse Map fallback ---';

CREATE TABLE t_exists_io
(
    id UInt64,
    m Map(String, String)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    index_granularity = 64,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'basic',
    map_serialization_version_for_zero_level_parts = 'basic',
    map_normalize_keys = 1;

INSERT INTO t_exists_io
SELECT
    number,
    if(
        number % 3 = 0,
        map(
            'k1', concat(hex(sipHash128(number, 1)), hex(sipHash128(number, 2)), hex(sipHash128(number, 3)), hex(sipHash128(number, 4)), hex(sipHash128(number, 5)), hex(sipHash128(number, 6)), hex(sipHash128(number, 7)), hex(sipHash128(number, 8))),
            'k2', concat(hex(sipHash128(number, 9)), hex(sipHash128(number, 10)), hex(sipHash128(number, 11)), hex(sipHash128(number, 12)), hex(sipHash128(number, 13)), hex(sipHash128(number, 14)), hex(sipHash128(number, 15)), hex(sipHash128(number, 16)))
        ),
        map(
            'k2', concat(hex(sipHash128(number, 17)), hex(sipHash128(number, 18)), hex(sipHash128(number, 19)), hex(sipHash128(number, 20)), hex(sipHash128(number, 21)), hex(sipHash128(number, 22)), hex(sipHash128(number, 23)), hex(sipHash128(number, 24)))
        )
    )
FROM numbers(512);

-- Verify both orders of SubstreamsCache sharing (`exists` before `key`/`m`, and `m`/`key` before `exists`).
SELECT
    countIf(mapContains(m, 'k1')),
    countIf(m['k1'] != ''),
    countIf(length(m['k1']) = 256),
    sum(length(m))
FROM t_exists_io;

SELECT
    sum(length(m)),
    countIf(m['k1'] != ''),
    countIf(mapContains(m, 'k1')),
    countIf(mapContains(m, 'k2')),
    countIf(mapContains(m, 'missing'))
FROM t_exists_io;

-- Verify `exists_<k>` on `basic` Wide parts reads only `size0` + `keys` (dramatically fewer bytes than `key_<k>` which reads `values`).
SELECT countIf(mapContains(m, 'k1')) FROM t_exists_io SETTINGS log_comment = 'ki_p1_exists_io_only', use_uncompressed_cache = 0, use_columns_cache = 0, enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 0, enable_filesystem_cache = 0;
SELECT countIf(m['k1'] != '') FROM t_exists_io SETTINGS log_comment = 'ki_p1_value_io_full', use_uncompressed_cache = 0, use_columns_cache = 0, enable_reads_from_columns_cache = 0, enable_writes_to_columns_cache = 0, enable_filesystem_cache = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    if(
        maxIf(ProfileEvents['ReadCompressedBytes'], log_comment = 'ki_p1_exists_io_only')
        < maxIf(ProfileEvents['ReadCompressedBytes'], log_comment = 'ki_p1_value_io_full') / 2,
        1, 0
    ) AS exists_skips_values_stream
FROM system.query_log
WHERE current_database = currentDatabase()
  AND type = 'QueryFinish'
  AND log_comment IN ('ki_p1_exists_io_only', 'ki_p1_value_io_full');

DROP TABLE t_exists_io;

-- Sparse Map column (`SerializationSparse` wrapping `SerializationMap`) exercises `SerializationMapLookupFallback`.
CREATE TABLE t_sparse_map
(
    id UInt64,
    m Map(String, Int64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 0.5,
    serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_sparse_map SELECT number, if(number % 20 = 0, map('hit', toInt64(number + 1), 'b', 2), map()) FROM numbers(200);
SELECT
    countIf(mapContains(m, 'hit')),
    sum(m['hit']),
    countIf(mapContains(m, 'absent')),
    sum(m['absent'])
FROM t_sparse_map;
DROP TABLE t_sparse_map;

-- Legacy `with_buckets` part read via `exists_<k>` and `key_<k>`, then merged under `map_normalize_keys`.
CREATE TABLE t_buckets_exists
(
    id UInt64,
    m Map(String, Int64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';

INSERT INTO t_buckets_exists VALUES (1, {'b': 2, 'a': 10, 'a': 99}), (2, {'c': 3});
ALTER TABLE t_buckets_exists MODIFY SETTING map_normalize_keys = 1;
SELECT id, mapContains(m, 'a'), m['a'], mapContains(m, 'c'), m['c'] FROM t_buckets_exists ORDER BY id;
INSERT INTO t_buckets_exists VALUES (3, {'a': 30});
OPTIMIZE TABLE t_buckets_exists FINAL;
SELECT id, m, mapContains(m, 'a'), m['a'] FROM t_buckets_exists ORDER BY id;
DROP TABLE t_buckets_exists;

SELECT '--- 3. Cross-type ALTER MODIFY COLUMN + lightweight UPDATE patches (Wide & Compact) ---';

-- Wide part: lightweight UPDATE (patch part!) followed by metadata-only `ALTER MODIFY COLUMN` changing value default (`Int32` 0 -> `String` '').
CREATE TABLE t_patch_wide
(
    id UInt64,
    m Map(String, Int32)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_patch_wide VALUES (1, {'a': 10, 'b': 20}), (2, {'b': 30}), (3, {'a': 40});
UPDATE t_patch_wide SET m = map('a', toInt32(99), 'c', toInt32(5)) WHERE id = 1;
UPDATE t_patch_wide SET m = map('b', toInt32(77)) WHERE id = 3;
ALTER TABLE t_patch_wide MODIFY COLUMN m Map(String, String) SETTINGS alter_sync = 0;

-- Absent key `'a'` on rows 2 and 3 must produce `''` (String default), NOT `'0'`, and patched values must apply without TYPE_MISMATCH.
SELECT id, m['a'], mapContains(m, 'a'), m['b'], m['c'] FROM t_patch_wide ORDER BY id;
DROP TABLE t_patch_wide;

-- Compact part (with and without substream marks): key type `Map(UInt32, Int64)` -> `Map(String, Int64)` and Tuple column growth.
CREATE TABLE t_cast_compact
(
    id UInt64,
    m Map(UInt32, Int64),
    t Tuple(a UInt64)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 1000000000,
    serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_cast_compact VALUES (1, {1: 100, 2: 200}, (10,)), (2, {10: 300}, (20,));
ALTER TABLE t_cast_compact MODIFY COLUMN m Map(String, Int64), MODIFY COLUMN t Tuple(a UInt64, m Map(String, Int64)) SETTINGS alter_sync = 0;
INSERT INTO t_cast_compact VALUES (3, {'01': 777, '1': 111}, (30, {'k': 55}));

-- On old part rows (1, 2): `'01'` is ABSENT (only `'1'` exists after `UInt32(1) -> String('1')`), and `t.m['k']` is 0.
SELECT id, m['01'], mapContains(m, '01'), m['1'], mapContains(m, '1'), t.m['k'], mapContains(t.m, 'k')
FROM t_cast_compact ORDER BY id;
DROP TABLE t_cast_compact;

SELECT '--- 4. Analyzer/Planner anti-double-read, shadowing, and storage wrappers ---';

CREATE TABLE t_opt_a
(
    id UInt64,
    dyn String,
    m Map(String, Int64),
    t Tuple(x UInt64, m Map(String, Int64)),
    arr Array(Tuple(m Map(String, Int64), `m.size0` Int64))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_normalize_keys = 1;

INSERT INTO t_opt_a VALUES (1, 'a', {'a': 10, 'b': 20}, (5, {'k': 7}), [({'p': 1}, 99)]);

-- Dynamic key + literal key must NOT rewrite `m['a']` into `m.key_a` alongside full `m`.
SELECT countIf(explain LIKE '%m.key_a%')
FROM (EXPLAIN actions = 1 SELECT m[dyn], m['a'] FROM t_opt_a);

-- Full Tuple + `t.m['k']` must NOT rewrite `t.m['k']` into `t.m.key_k` alongside full `t`.
SELECT countIf(explain LIKE '%t.m.key_k%')
FROM (EXPLAIN actions = 1 SELECT t, t.m['k'] FROM t_opt_a);

-- Array(Tuple(m Map, `m.size0` Int64)) shadowing: `length(arr.m)` must NOT bind to sibling `arr.m.size0`.
SELECT countIf(explain LIKE '%arr.m.size0%')
FROM (EXPLAIN actions = 1 SELECT length(arr.m) FROM t_opt_a);
SELECT arr.m, arr.`m.size0`, length(arr.m) FROM t_opt_a;

-- StorageMerge forwards `hasNormalizedMapKeys`.
CREATE TABLE t_opt_b AS t_opt_a;
INSERT INTO t_opt_b VALUES (2, 'b', {'a': 30, 'b': 40}, (6, {'k': 8}), [({'q': 2}, 88)]);
CREATE TABLE t_opt_merge AS t_opt_a ENGINE = Merge(currentDatabase(), '^t_opt_[ab]$');

SELECT countIf(explain LIKE '%m.key_a%') > 0
FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_opt_merge);
SELECT id, m['a'], mapContains(m, 'b') FROM t_opt_merge ORDER BY id;

-- StorageBuffer and StorageMaterializedView over `map_normalize_keys`.
CREATE TABLE t_opt_buf AS t_opt_a ENGINE = Buffer(currentDatabase(), t_opt_a, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
INSERT INTO t_opt_buf VALUES (3, 'a', {'a': 50}, (7, {'k': 9}), []);
SELECT id, m['a'], mapContains(m, 'a') FROM t_opt_buf ORDER BY id;

CREATE MATERIALIZED VIEW t_opt_mv TO t_opt_b AS SELECT * FROM t_opt_a;
SELECT id, m['a'], mapContains(m, 'a') FROM t_opt_mv ORDER BY id;

-- Distributed shard query with `additional_table_filters` stays safe and exact.
CREATE TABLE t_opt_dist AS t_opt_a ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_opt_a);
SELECT id, m['a'], mapContains(m, 'b')
FROM t_opt_dist
ORDER BY id
SETTINGS prefer_localhost_replica = 0, additional_table_filters = {'t_opt_a': 'id = 1 AND length(m) > 0'};

DROP TABLE t_opt_dist;
DROP VIEW t_opt_mv;
DROP TABLE t_opt_buf;
DROP TABLE t_opt_merge;
DROP TABLE t_opt_b;
DROP TABLE t_opt_a;

SELECT '--- 5. Adversarial review regressions: GROUP BY tupleElement, key indexes, wrapper safety, MATERIALIZED DDL ---';

-- 5a. P1-A & P2-3: MATERIALIZED/DEFAULT non-invariant guardrail bypass + ALIAS pure path support.
CREATE TABLE t_mat_bad_part (
    id UInt64,
    m Map(String, Int64),
    k String MATERIALIZED mapKeys(m)[1]
) ENGINE = MergeTree PARTITION BY k ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_mat_bad_order (
    id UInt64,
    m Map(String, Int64),
    k String MATERIALIZED mapKeys(m)[1]
) ENGINE = MergeTree ORDER BY (k, id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_mat_bad_map2 (
    id UInt64,
    m Map(String, Int64),
    m2 Map(String, Int64) MATERIALIZED map(mapKeys(m)[1], toInt64(1))
) ENGINE = MergeTree ORDER BY (m2['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_mat_alias_ok (
    id UInt64,
    m Map(String, Int64) DEFAULT map('z', 1, 'a', 2),
    k_inv Int64 MATERIALIZED m['k'],
    k_raw String MATERIALIZED mapKeys(m)[1],
    a Map(String, Int64) ALIAS m,
    PROJECTION p_alias (SELECT a['k'], count() GROUP BY a['k'])
) ENGINE = MergeTree PARTITION BY k_inv ORDER BY (m['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_mat_alias_ok (id, m) VALUES (1, {'z': 1, 'k': 5}), (2, {'k': 10, 'a': 2});
SELECT id, k_inv, k_raw, a['k'] FROM t_mat_alias_ok ORDER BY id;
DROP TABLE t_mat_alias_ok;

-- 5b. P1-1: Primary key, partition key, and skip index pruning on DDL-allowed `m['k']` and `Tuple` key expressions.
CREATE TABLE t_idx_key (
    id UInt64,
    m Map(String, Int64),
    INDEX idx m['k'] TYPE minmax GRANULARITY 1
) ENGINE = MergeTree
PARTITION BY m['p']
ORDER BY (m['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_idx_key VALUES (1, {'p': 1, 'k': 5}), (2, {'p': 2, 'k': 10});
SELECT id FROM t_idx_key WHERE m['k'] = 5 SETTINGS force_primary_key = 1;
SELECT id FROM t_idx_key WHERE m['k'] = 5 SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_idx_key;

CREATE TABLE t_idx_tuple (
    id UInt64,
    t Tuple(x UInt64, m Map(String, Int64))
) ENGINE = MergeTree
ORDER BY (tupleElement(t, -1)['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_idx_tuple VALUES (1, (10, {'k': 5})), (2, (20, {'k': 10}));
SELECT id FROM t_idx_tuple WHERE tupleElement(t, -1)['k'] = 5 SETTINGS force_primary_key = 1;
DROP TABLE t_idx_tuple;

CREATE TABLE t_idx_tuple_sub (
    id UInt64,
    t Tuple(x UInt64, m Map(String, Int64))
) ENGINE = MergeTree
ORDER BY (t.m['k'], id)
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_idx_tuple_sub VALUES (1, (10, {'k': 5})), (2, (20, {'k': 10}));
SELECT id FROM t_idx_tuple_sub WHERE t.m['k'] = 5 SETTINGS force_primary_key = 1;
DROP TABLE t_idx_tuple_sub;

-- 5c. P0-1: GROUP BY tupleElement(t, 'm') + SELECT/HAVING tupleElement(t, 'm')['k'] + anti-double-read.
CREATE TABLE t_grp_te (
    id UInt64,
    t Tuple(m Map(String, Int64), x Int64)
) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_grp_te VALUES (1, ({'k': 10, 'b': 1}, 1)), (2, ({'k': 10, 'b': 1}, 2)), (3, ({'k': 0}, 3));
SELECT tupleElement(t, 'm')['k'], count() FROM t_grp_te GROUP BY tupleElement(t, 'm') ORDER BY 1;
SELECT tupleElement(t, 'm') FROM t_grp_te GROUP BY tupleElement(t, 'm') HAVING tupleElement(t, 'm')['k'] > 0;
SELECT tupleElement(t, 'm') FROM t_grp_te WHERE tupleElement(t, 'm')['k'] = 10 GROUP BY tupleElement(t, 'm');
SELECT countIf(explain LIKE '%t.m.key_k%') FROM (EXPLAIN actions = 1 SELECT tupleElement(t, 'm'), tupleElement(t, 'm')['k'] FROM t_grp_te);
SELECT countIf(explain LIKE '%t.m.key_k%') FROM (EXPLAIN actions = 1 SELECT tupleElement(t, 'm'), t.m['k'] FROM t_grp_te);
SELECT countIf(explain LIKE '%t.m.key_k%') FROM (EXPLAIN actions = 1 SELECT t.m, tupleElement(t, 'm')['k'] FROM t_grp_te);
DROP TABLE t_grp_te;

-- 5d. P0-2 & P0-3: StorageMerge heterogeneous schemas + target shadowing columns across Buffer/MV/Merge.
CREATE TABLE t_het_1 (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
CREATE TABLE t_het_2 (id UInt64, m Map(String, String)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
CREATE TABLE t_het_3 (id UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
CREATE TABLE t_het_4 (id UInt64, m Map(UInt32, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_het_1 VALUES (1, {'a': 5}), (2, {});
INSERT INTO t_het_2 VALUES (3, {'a': 'hi'}), (4, {});
INSERT INTO t_het_3 VALUES (5);
INSERT INTO t_het_4 VALUES (6, {1: 100});

CREATE TABLE t_het_merge_val (id UInt64, m Map(String, String)) ENGINE = Merge(currentDatabase(), '^t_het_[12]$');
SELECT id, m['a'], mapContains(m, 'a') FROM t_het_merge_val ORDER BY id;
CREATE TABLE t_het_merge_def (id UInt64, m Map(String, Int64) DEFAULT map('a', 42)) ENGINE = Merge(currentDatabase(), '^t_het_[13]$');
SELECT countIf(explain LIKE '%m.key_a%') FROM (EXPLAIN actions = 1 SELECT m['a'] FROM t_het_merge_def);
SELECT id, m['a'], mapContains(m, 'a') FROM t_het_merge_def ORDER BY id;
CREATE TABLE t_het_merge_key (id UInt64, m Map(String, Int64)) ENGINE = Merge(currentDatabase(), '^t_het_[14]$');
SELECT id, m['01'], mapContains(m, '1') FROM t_het_merge_key ORDER BY id;
DROP TABLE t_het_merge_key;
DROP TABLE t_het_merge_def;
DROP TABLE t_het_merge_val;
DROP TABLE t_het_4;
DROP TABLE t_het_3;
DROP TABLE t_het_2;
DROP TABLE t_het_1;

CREATE TABLE t_shadow_dst (id UInt64, m Map(String, Int64), `m.key_a` Int64, `m.exists_a` UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_normalize_keys = 1;
INSERT INTO t_shadow_dst VALUES (1, {'a': 10}, 999, 0);
CREATE TABLE t_shadow_buf (id UInt64, m Map(String, Int64))
ENGINE = Buffer(currentDatabase(), t_shadow_dst, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
CREATE TABLE t_shadow_merge (id UInt64, m Map(String, Int64))
ENGINE = Merge(currentDatabase(), '^t_shadow_dst$');
CREATE MATERIALIZED VIEW t_shadow_mv TO t_shadow_dst (id UInt64, m Map(String, Int64)) AS SELECT id, m FROM t_shadow_dst;
SELECT m['a'], mapContains(m, 'a') FROM t_shadow_buf;
SELECT m['a'], mapContains(m, 'a') FROM t_shadow_merge;
SELECT m['a'], mapContains(m, 'a') FROM t_shadow_mv;
DROP VIEW t_shadow_mv;
DROP TABLE t_shadow_merge;
DROP TABLE t_shadow_buf;
DROP TABLE t_shadow_dst;

-- 5e. P1-3: Map(String, Tuple(a Array(Int64), `a.size0` Int64)) shadowing.
CREATE TABLE t_map_tuple_shadow (
    id UInt64,
    m Map(String, Tuple(a Array(Int64), `a.size0` Int64))
) ENGINE = Memory;
INSERT INTO t_map_tuple_shadow VALUES (1, {'k': ([10, 20, 30], 999)});
SELECT countIf(explain LIKE '%a.size0%') FROM (EXPLAIN actions = 1 SELECT length(m.values.a) FROM t_map_tuple_shadow);
SELECT length(m.values.a) FROM t_map_tuple_shadow;
DROP TABLE t_map_tuple_shadow;

-- 5f. P2-1: Asymmetric `map_serialization_version` (`with_buckets` / `basic`) with `map_normalize_keys = 1` normalizes legacy parts on merge.
CREATE TABLE t_asym_ki (id UInt64, m Map(String, Int64)) ENGINE = MergeTree ORDER BY id
SETTINGS serialization_info_version = 'with_types', map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'basic';
INSERT INTO t_asym_ki VALUES (1, {'z': 1, 'a': 2, 'z': 9});
ALTER TABLE t_asym_ki MODIFY SETTING map_normalize_keys = 1;
INSERT INTO t_asym_ki VALUES (2, {'b': 3, 'a': 4});
OPTIMIZE TABLE t_asym_ki FINAL;
SELECT id, m FROM t_asym_ki ORDER BY id;
DROP TABLE t_asym_ki;
