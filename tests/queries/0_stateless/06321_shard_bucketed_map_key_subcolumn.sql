SET optimize_functions_to_subcolumns = 1;
SET query_plan_remove_unused_subcolumns = 1;
SET optimize_move_to_prewhere = 0;
SET optimize_read_in_order = 0;
SET query_plan_optimize_lazy_materialization = 0;
SET enable_parallel_replicas = 0;
SET parallel_replicas_plan_based = 0;
SET serialize_query_plan = 0;
SET make_distributed_plan = 0;
SET optimize_skip_unused_shards = 0;
SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET use_uncompressed_cache = 0;
SET use_columns_cache = 0;

DROP TABLE IF EXISTS t_shard_map_local;
DROP TABLE IF EXISTS t_shard_map_dist;
DROP VIEW IF EXISTS v_shard_map_local;
DROP TABLE IF EXISTS t_shard_map_dim;
DROP TABLE IF EXISTS t_shard_map_basic;
DROP TABLE IF EXISTS t_shard_map_shadow_local;
DROP TABLE IF EXISTS t_shard_map_shadow_dist;
DROP TABLE IF EXISTS t_shard_map_idx_local;
DROP TABLE IF EXISTS t_shard_map_idx_dist;
DROP TABLE IF EXISTS t_shard_map_rep;
DROP TABLE IF EXISTS t_shard_map_sum;
DROP TABLE IF EXISTS t_shard_map_mut;
DROP TABLE IF EXISTS t_shard_map_wide_local;
DROP TABLE IF EXISTS t_shard_map_wide_dist;
DROP TABLE IF EXISTS t_shard_map_dst_local;
DROP TABLE IF EXISTS t_shard_map_dst_dist;
DROP TABLE IF EXISTS t_shard_map_bf_local;
DROP TABLE IF EXISTS t_shard_map_bf_dist;
DROP ROW POLICY IF EXISTS rp_shard_map ON t_shard_map_rls_local;
DROP TABLE IF EXISTS t_shard_map_rls_dist;
DROP TABLE IF EXISTS t_shard_map_rls_local;

CREATE TABLE t_shard_map_local
(
    event UInt32,
    id UInt64,
    id_plus_one UInt64 ALIAS id + 1,
    m_alias Map(String, Int64) ALIAS int_params,
    string_params Map(String, LowCardinality(Nullable(String))),
    int_params Map(String, Int64),
    num_params Map(Int64, String),
    mi8_params Map(Int8, String),
    mu64_params Map(UInt64, String),
    fs_params Map(FixedString(4), Int64),
    enum_params Map(Enum8('a' = 1, 'b' = 2, 'c' = 3), Int64),
    lc_params Map(LowCardinality(String), Int64),
    nested Tuple(tag String, m Map(String, Int64)),
    tuple_val_params Map(String, Tuple(a UInt64, b String))
)
ENGINE = MergeTree
ORDER BY (event, id)
SETTINGS
    index_granularity = 20,
    index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    propagate_types_serialization_versions_to_nested_types = 1,
    max_buckets_in_map = 8,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0;

INSERT INTO t_shard_map_local
SELECT
    intDiv(number, 20) AS event,
    number AS id,
    mapFromArrays(
        arrayMap(j -> concat('k_', toString(intDiv(number, 20) * 100 + (number % 10) * 10 + j)), range(10)),
        arrayMap(j -> toNullable(concat('val_', toString(intDiv(number, 20) * 100 + (number % 10) * 10 + j))), range(10))
    ) AS string_params,
    mapFromArrays(
        arrayMap(j -> concat('k_', toString(intDiv(number, 20) * 100 + (number % 10) * 10 + j)), range(10)),
        arrayMap(j -> toInt64(intDiv(number, 20) * 100 + (number % 10) * 10 + j + 1), range(10))
    ) AS int_params,
    map(toInt64(-5), concat('neg_', toString(number)), toInt64(42), concat('pos_', toString(number))) AS num_params,
    map(toInt8(1), concat('i8_', toString(number)), toInt8(-2), 'neg2') AS mi8_params,
    map(toUInt64(42), concat('u64_', toString(number))) AS mu64_params,
    map(toFixedString('ab\0\0', 4), toInt64(10 + number), toFixedString('abcd', 4), toInt64(20 + number)) AS fs_params,
    map(CAST('a', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), toInt64(number), CAST('c', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), toInt64(number * 2)) AS enum_params,
    map(CAST('lc_hit', 'LowCardinality(String)'), toInt64(number + 7), CAST('lc_other', 'LowCardinality(String)'), toInt64(1)) AS lc_params,
    tuple(concat('t_', toString(number)), map('nk', toInt64(number + 100), 'other', toInt64(1))) AS nested,
    map('tk', tuple(toUInt64(number + 5), concat('tv_', toString(number)))) AS tuple_val_params
FROM numbers(200);

CREATE VIEW v_shard_map_local AS SELECT * FROM t_shard_map_local;

CREATE TABLE t_shard_map_dist AS t_shard_map_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_local, id);

CREATE TABLE t_shard_map_dim (id UInt64, label String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shard_map_dim VALUES (80, 'hit_80'), (82, 'hit_82');

CREATE TABLE t_shard_map_basic (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic';
INSERT INTO t_shard_map_basic VALUES (1, {'k': 10, 'other': 20});

SELECT '--- 1. Distributed agg + filter (prefer_localhost_replica = 0 and 1) ---';
SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 0;
SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1;

-- Verify local shard ReadFromMergeTree reads key subcolumns without reading full Maps.
SELECT
    countIf(explain LIKE '%string_params.key_k_400%') > 0,
    countIf(explain LIKE '%int_params.key_k_400%') > 0,
    countIf(explain LIKE '% Output: %' AND (explain LIKE '%string_params,%' OR explain LIKE '%string_params' OR explain LIKE '%int_params,%' OR explain LIKE '%int_params')) = 0
FROM (
    EXPLAIN PLAN header = 1, actions = 1
    SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1
);

-- Verify WHERE on bucketed Map key promotes to PREWHERE on `string_params.key_k_400`.
SELECT countIf(explain LIKE '%Prewhere filter column:%string_params.key_k_400%') > 0
FROM (
    EXPLAIN PLAN actions = 1
    SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1, optimize_move_to_prewhere = 1
);

SELECT '--- 2. cluster(), PREWHERE, GROUP BY/HAVING, ORDER BY/LIMIT, window, JOIN, GLOBAL JOIN ---';
SELECT count(), sum(int_params['k_400'])
FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_local)
WHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0;

SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
PREWHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0;

SELECT a.string_params['k_400'] AS v, count(), sum(a.id_plus_one)
FROM t_shard_map_dist AS a
WHERE a.string_params['k_400'] IS NOT NULL
GROUP BY v
HAVING v = 'val_400'
ORDER BY v
SETTINGS prefer_localhost_replica = 0;

SELECT id, string_params['k_400'], row_number() OVER (ORDER BY id) AS rn
FROM t_shard_map_dist
WHERE string_params['k_400'] = 'val_400'
ORDER BY id, rn
LIMIT 4
SETTINGS prefer_localhost_replica = 0;

SELECT a.id, a.string_params['k_400'], b.label
FROM t_shard_map_dist AS a
JOIN t_shard_map_dim AS b ON a.id = b.id
ORDER BY a.id
SETTINGS prefer_localhost_replica = 0;

SELECT a.id, a.string_params['k_400'], b.int_params['k_400']
FROM t_shard_map_dist AS a
GLOBAL JOIN t_shard_map_dist AS b ON a.id = b.id
WHERE a.id = 80
ORDER BY a.id
SETTINGS prefer_localhost_replica = 0, optimize_skip_unused_shards = 0;

SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
WHERE id IN (SELECT id FROM t_shard_map_dim) AND string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0;

SELECT id, string_params['k_400'], arrayMap(x -> x + int_params['k_400'], [1, 2])
FROM t_shard_map_dist
WHERE string_params['k_400'] = 'val_400'
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

SELECT '--- 3. Subqueries, Views, CTEs, ORDER BY/LIMIT/OFFSET, make_distributed_plan, toggles ---';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT string_params['k_400'], int_params['k_400'] FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT string_params['k_400'] FROM v_shard_map_local WHERE int_params['k_400'] > 0)
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 WITH c AS (SELECT * FROM t_shard_map_local) SELECT int_params['k_400'] FROM c ORDER BY id LIMIT 2 OFFSET 1)
WHERE explain LIKE '% Output: %';

SELECT sum(int_params['k_400'])
FROM (SELECT * FROM t_shard_map_local)
WHERE string_params['k_400'] = 'val_400'
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1;

-- Non-bucketed Map table must keep reading full `m`.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT id, m['k'] FROM (SELECT * FROM t_shard_map_basic))
WHERE explain LIKE '% Output: %';

-- `arrayElementOrNull` returns NULL for missing keys, so it must NOT be rewritten to `m.key_<k>`.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT id, arrayElementOrNull(int_params, 'k_400') FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';
SELECT id, arrayElementOrNull(int_params, 'k_400') FROM (SELECT * FROM t_shard_map_local) WHERE id IN (0, 80) ORDER BY id;

-- Both settings gates disable Map key subcolumn pushdown.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT string_params['k_400'] FROM (SELECT * FROM t_shard_map_local) SETTINGS optimize_functions_to_subcolumns = 0)
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT string_params['k_400'] FROM (SELECT * FROM t_shard_map_local) SETTINGS query_plan_remove_unused_subcolumns = 0)
WHERE explain LIKE '% Output: %';

SELECT '--- 4. Key types, out-of-range integers, FixedString, Enum, LC, Nullable const, Tuple values ---';
SELECT
    id,
    num_params[-5],
    num_params[42],
    mi8_params[1],
    mi8_params[-2],
    mi8_params[1000],
    mu64_params[42],
    mu64_params[-1],
    fs_params[toFixedString('ab\0\0', 4)],
    fs_params['abcd'],
    fs_params['ab'],
    enum_params['a'],
    enum_params[3],
    enum_params[99],
    lc_params['lc_hit'],
    nested.m['nk'],
    string_params[toNullable('k_400')],
    string_params[CAST(NULL, 'Nullable(String)')],
    tuple_val_params['tk'].a
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

SELECT
    id,
    num_params[-5],
    num_params[42],
    mi8_params[1],
    mi8_params[-2],
    mi8_params[1000],
    mu64_params[42],
    mu64_params[-1],
    fs_params[toFixedString('ab\0\0', 4)],
    fs_params['abcd'],
    fs_params['ab'],
    enum_params['a'],
    enum_params[3],
    enum_params[99],
    lc_params['lc_hit'],
    nested.m['nk'],
    string_params[toNullable('k_400')],
    string_params[CAST(NULL, 'Nullable(String)')],
    tuple_val_params['tk'].a
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, optimize_functions_to_subcolumns = 0;

-- Verify exact subcolumn outputs for valid keys vs fallback for invalid/out-of-range keys.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (
    EXPLAIN actions = 1
    SELECT num_params[-5], num_params[42], mi8_params[1], mi8_params[-2], mu64_params[42],
           fs_params['abcd'], enum_params['a'], enum_params[3], lc_params['lc_hit'],
           string_params[toNullable('k_400')], tuple_val_params['tk'].a
    FROM (SELECT * FROM t_shard_map_local)
)
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (
    EXPLAIN actions = 1
    SELECT mi8_params[1000], mu64_params[-1], fs_params['ab'], enum_params[99], string_params[CAST(NULL, 'Nullable(String)')]
    FROM (SELECT * FROM t_shard_map_local)
)
WHERE explain LIKE '% Output: %';

SELECT '--- 5. Anti-double-read, ALIAS over Map, m.keys + m[k] ---';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT int_params['k_400'], int_params FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT int_params['k_400'], length(int_params), empty(int_params), notEmpty(int_params) FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT int_params['k_400'], int_params.keys FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';

SELECT id, m_alias['k_400'], int_params['k_400']
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

SELECT '--- 6. Shadowed physical column `m.key_x`, FINAL, pending mutation ---';
CREATE TABLE t_shard_map_shadow_local (id UInt64, m Map(String, Int64), `m.key_x` Int64)
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0;
INSERT INTO t_shard_map_shadow_local VALUES (1, {'x': 10, 'y': 20}, 999);
CREATE TABLE t_shard_map_shadow_dist AS t_shard_map_shadow_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_shadow_local, id);

SELECT id, m['x'], m['y'], `m.key_x` FROM t_shard_map_shadow_dist ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT m['x'] FROM (SELECT m FROM t_shard_map_shadow_local))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT m['y'] FROM (SELECT m FROM t_shard_map_shadow_local))
WHERE explain LIKE '% Output: %';

CREATE TABLE t_shard_map_rep (id UInt64, m Map(String, Int64))
ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4, map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0;
INSERT INTO t_shard_map_rep VALUES (1, {'a': 10});
INSERT INTO t_shard_map_rep VALUES (1, {'a': 20});
SELECT id, m['a'] FROM (SELECT * FROM t_shard_map_rep FINAL);
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT id, m['a'] FROM (SELECT * FROM t_shard_map_rep FINAL))
WHERE explain LIKE '% Output: %';

CREATE TABLE t_shard_map_sum (id UInt64, m Map(String, Int64))
ENGINE = SummingMergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4, map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0;
INSERT INTO t_shard_map_sum VALUES (1, {'a': 10});
INSERT INTO t_shard_map_sum VALUES (1, {'a': 20});
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT id, m['a'] FROM (SELECT * FROM t_shard_map_sum FINAL))
WHERE explain LIKE '% Output: %';

CREATE TABLE t_shard_map_mut (id UInt64, m Map(String, Int64))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4, map_buckets_strategy = 'constant', map_buckets_min_avg_size = 0;
SYSTEM STOP MERGES t_shard_map_mut;
INSERT INTO t_shard_map_mut VALUES (1, {'a': 10});
ALTER TABLE t_shard_map_mut UPDATE m = map('a', 999) WHERE id = 1 SETTINGS mutations_sync = 0;
SELECT id, m['a'] FROM (SELECT * FROM t_shard_map_mut) SETTINGS apply_mutations_on_fly = 1;
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT id, m['a'] FROM (SELECT * FROM t_shard_map_mut) SETTINGS apply_mutations_on_fly = 1)
WHERE explain LIKE '% Output: %';
SYSTEM START MERGES t_shard_map_mut;

SELECT '--- 7. Subcolumn skip index on `m.key_k` ---';
CREATE TABLE t_shard_map_idx_local
(
    id UInt64,
    m_subidx Map(String, Int64),
    INDEX idx_sub m_subidx.key_k TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS
    index_granularity = 10,
    min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 4,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0;
INSERT INTO t_shard_map_idx_local SELECT number, map('k', toInt64(number)) FROM numbers(40);
CREATE TABLE t_shard_map_idx_dist AS t_shard_map_idx_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_idx_local, id);

SELECT count() FROM t_shard_map_idx_dist WHERE m_subidx['k'] = 25
SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_sub';

SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT count() FROM (SELECT * FROM t_shard_map_idx_local) WHERE m_subidx['k'] = 25)
WHERE explain LIKE '% Output: %';

SELECT '--- 8. Remote shard I/O volume reduction on wide bucketed Map ---';
CREATE TABLE t_shard_map_wide_local (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 16,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0;

INSERT INTO t_shard_map_wide_local
SELECT
    number,
    mapFromArrays(
        arrayMap(j -> concat('k_', leftPad(toString(j), 3, '0')), range(160)),
        arrayMap(j -> concat('payload_', toString(j), '_', repeat('x', 32)), range(160))
    )
FROM numbers(2000);

CREATE TABLE t_shard_map_wide_dist AS t_shard_map_wide_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_wide_local, id);

SELECT count(), any(m['k_042'])
FROM t_shard_map_wide_dist
WHERE m['k_042'] != ''
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 1,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_wide_opt_on';

SELECT count(), any(m['k_042'])
FROM t_shard_map_wide_dist
WHERE m['k_042'] != ''
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_wide_opt_off';

SYSTEM FLUSH LOGS query_log;

SELECT
    countIf(log_comment = 'shard_map_wide_opt_on') >= 1,
    countIf(log_comment = 'shard_map_wide_opt_off') >= 1,
    maxIf(read_bytes, log_comment = 'shard_map_wide_opt_off') > 4 * maxIf(read_bytes, log_comment = 'shard_map_wide_opt_on')
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_wide_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment IN ('shard_map_wide_opt_on', 'shard_map_wide_opt_off');

SELECT '--- 9. Non-injective DateTime DST repeated hour must not alias keys ---';
CREATE TABLE t_shard_map_dst_local (id UInt64, m Map(DateTime('Europe/Berlin'), String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_shard_map_dst_local
SELECT 1, map(toDateTime(1761438600, 'Europe/Berlin'), 'first', toDateTime(1761442200, 'Europe/Berlin'), 'second');
CREATE TABLE t_shard_map_dst_dist AS t_shard_map_dst_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_dst_local, id);

SELECT m[toDateTime(1761438600, 'Europe/Berlin')], m[toDateTime(1761442200, 'Europe/Berlin')] FROM t_shard_map_dst_local;
SELECT m[toDateTime(1761438600, 'Europe/Berlin')], m[toDateTime(1761442200, 'Europe/Berlin')] FROM (SELECT * FROM t_shard_map_dst_local);
SELECT m[toDateTime(1761438600, 'Europe/Berlin')], m[toDateTime(1761442200, 'Europe/Berlin')] FROM t_shard_map_dst_dist SETTINGS prefer_localhost_replica = 0;

SELECT '--- 10. All Map functions (mapKeys, mapValues, length, empty, notEmpty, mapContainsKey, mapContainsValue, has, notHas) ---';
SELECT
    sum(length(int_params)),
    countIf(empty(int_params)),
    countIf(notEmpty(int_params)),
    countIf(mapContainsKey(int_params, 'k_400')),
    countIf(mapContainsValue(int_params, 401)),
    countIf(has(int_params, 'k_400')),
    countIf(notHas(int_params, 'k_400')),
    countIf(mapContainsKey(int_params, NULL)),
    countIf(has(int_params, NULL))
FROM t_shard_map_dist
SETTINGS prefer_localhost_replica = 0;

SELECT
    sum(length(int_params)),
    countIf(empty(int_params)),
    countIf(notEmpty(int_params)),
    countIf(mapContainsKey(int_params, 'k_400')),
    countIf(mapContainsValue(int_params, 401)),
    countIf(has(int_params, 'k_400')),
    countIf(notHas(int_params, 'k_400')),
    countIf(mapContainsKey(int_params, NULL)),
    countIf(has(int_params, NULL))
FROM t_shard_map_dist
SETTINGS prefer_localhost_replica = 0, optimize_functions_to_subcolumns = 0;

SELECT id, mapKeys(int_params), mapValues(int_params), mapKeys(lc_params), mapContainsKey(lc_params, 'lc_hit'), has(lc_params, 'lc_hit'), notHas(lc_params, 'lc_hit')
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

-- On non-bucketed `t_shard_map_basic`, keys/values/size0 functions push down while `m['k'] + length(m)` stays whole.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapKeys(m), mapContainsKey(m, 'k'), has(m, 'k'), notHas(m, 'k') FROM (SELECT * FROM t_shard_map_basic))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapValues(m), mapContainsValue(m, 10) FROM (SELECT * FROM t_shard_map_basic))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT length(m), empty(m), notEmpty(m) FROM (SELECT * FROM t_shard_map_basic))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT m['k'], length(m) FROM (SELECT * FROM t_shard_map_basic))
WHERE explain LIKE '% Output: %';

-- `has`/`notHas` on `LowCardinality` key stays whole while `mapKeys`/`mapContainsKey` push down.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapKeys(lc_params), mapContainsKey(lc_params, 'lc_hit') FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT has(lc_params, 'lc_hit'), notHas(lc_params, 'lc_hit') FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';

-- Multi-level subquery, nested `m['k']` inside `mapContainsKey`, PREWHERE auto-promotion, and `optimize_functions_to_subcolumns = 0`.
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapContainsKey(int_params, toString(int_params['k_400'])) FROM (SELECT * FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapContainsKey(int_params, k) FROM (SELECT int_params, toString(int_params['k_400']) AS k FROM t_shard_map_local))
WHERE explain LIKE '% Output: %';
SELECT countIf(explain LIKE '%Prewhere filter column:%int_params.size0%') > 0
FROM (EXPLAIN actions = 1 SELECT id, int_params['k_400'] FROM (SELECT * FROM t_shard_map_local) WHERE notEmpty(int_params) SETTINGS optimize_move_to_prewhere = 1);
SELECT countIf(explain LIKE '%Prewhere filter column:%int_params.keys%') > 0
FROM (EXPLAIN actions = 1 SELECT id, int_params['k_400'] FROM (SELECT * FROM t_shard_map_local) WHERE mapContainsKey(int_params, 'k_400') SETTINGS optimize_move_to_prewhere = 1);
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9)))
FROM (EXPLAIN actions = 1 SELECT mapKeys(int_params), mapValues(int_params), length(int_params), empty(int_params), notEmpty(int_params), mapContainsKey(int_params, 'k_400'), has(int_params, 'k_400') FROM (SELECT * FROM t_shard_map_local) SETTINGS optimize_functions_to_subcolumns = 0)
WHERE explain LIKE '% Output: %';

-- Skip index on `mapKeys(m)` keeps pruning intact when `m` is indexed.
CREATE TABLE t_shard_map_bf_local (id UInt64, m Map(String, String), INDEX idx_mk mapKeys(m) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_shard_map_bf_local VALUES (1, {'k1': 'v1'}), (2, {'k2': 'v2'}), (3, {'k3': 'v3'});
CREATE TABLE t_shard_map_bf_dist AS t_shard_map_bf_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_bf_local, id);
SELECT id FROM t_shard_map_bf_dist WHERE mapContainsKey(m, 'k2') ORDER BY id SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_mk';

SELECT '--- 11. Explicit PREWHERE subcolumn pushdown on shards and views ---';
-- Verify explicit PREWHERE on Distributed local read rewrites both PREWHERE and SELECT Map keys
-- via `removeUnusedSubcolumns` (with the analyzer shard pass disabled).
SELECT
    countIf(explain LIKE '%string_params.key_k_400%') > 0,
    countIf(explain LIKE '%int_params.key_k_400%') > 0
FROM (
    EXPLAIN PLAN header = 1, actions = 1
    SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist PREWHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1, optimize_functions_to_subcolumns_on_shards = 0
);

-- Verify non-Map Tuple `getSubcolumn` inside explicit PREWHERE also pushes down even when `optimize_functions_to_subcolumns = 0`.
SELECT countIf(explain LIKE '%nested.tag%') > 0
FROM (
    EXPLAIN actions = 1
    SELECT id FROM t_shard_map_local PREWHERE getSubcolumn(nested, 'tag') = 't_80'
    SETTINGS optimize_functions_to_subcolumns = 0
);

-- Pure PREWHERE on wide bucketed Map (Map column is not in SELECT) reduces remote shard I/O > 4x.
SELECT count(), sum(id)
FROM t_shard_map_wide_dist
PREWHERE m['k_042'] != ''
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 1,
    optimize_functions_to_subcolumns_on_shards = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_wide_prewhere_opt_on';

SELECT count(), sum(id)
FROM t_shard_map_wide_dist
PREWHERE m['k_042'] != ''
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_wide_prewhere_opt_off';

-- `cluster(..., view(SELECT ... FROM ... PREWHERE ...))` pushes down PREWHERE key subcolumns on remote shards.
SELECT count(), sum(id)
FROM cluster('test_cluster_two_shards_localhost', view(
    SELECT id
    FROM {CLICKHOUSE_DATABASE:Identifier}.t_shard_map_wide_local
    PREWHERE m['k_042'] != ''
))
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 1,
    optimize_functions_to_subcolumns_on_shards = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_view_prewhere_opt_on';

SELECT count(), sum(id)
FROM cluster('test_cluster_two_shards_localhost', view(
    SELECT id
    FROM {CLICKHOUSE_DATABASE:Identifier}.t_shard_map_wide_local
    PREWHERE m['k_042'] != ''
))
SETTINGS
    prefer_localhost_replica = 0,
    optimize_functions_to_subcolumns = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    log_comment = 'shard_map_view_prewhere_opt_off';

SYSTEM FLUSH LOGS query_log;

SELECT
    countIf(log_comment = 'shard_map_wide_prewhere_opt_on') >= 1,
    countIf(log_comment = 'shard_map_wide_prewhere_opt_off') >= 1,
    maxIf(read_bytes, log_comment = 'shard_map_wide_prewhere_opt_off') > 4 * maxIf(read_bytes, log_comment = 'shard_map_wide_prewhere_opt_on'),
    countIf(log_comment = 'shard_map_view_prewhere_opt_on') >= 1,
    countIf(log_comment = 'shard_map_view_prewhere_opt_off') >= 1,
    maxIf(read_bytes, log_comment = 'shard_map_view_prewhere_opt_off') > 4 * maxIf(read_bytes, log_comment = 'shard_map_view_prewhere_opt_on')
FROM system.query_log
WHERE event_date >= yesterday()
  AND type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_wide_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment IN (
      'shard_map_wide_prewhere_opt_on',
      'shard_map_wide_prewhere_opt_off',
      'shard_map_view_prewhere_opt_on',
      'shard_map_view_prewhere_opt_off'
  );

-- PREWHERE key + SELECT same & different keys on the same Map, and `remove_prewhere_column = false`.
SELECT id, string_params['k_400'], string_params['k_401'], int_params['k_401']
FROM t_shard_map_dist
PREWHERE string_params['k_400'] = 'val_400'
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

SELECT id, string_params['k_400'] = 'val_400'
FROM t_shard_map_dist
PREWHERE string_params['k_400'] = 'val_400'
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

-- Pass-through subcolumn already present in `all_column_names` alongside PREWHERE on the parent Map preserves header order.
SELECT id, v
FROM cluster('test_cluster_two_shards_localhost', view(
    SELECT id, string_params.key_k_400 AS v
    FROM {CLICKHOUSE_DATABASE:Identifier}.t_shard_map_local
    PREWHERE string_params['k_400'] = 'val_400'
))
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

-- Whole Map also required in SELECT keeps Map whole while PREWHERE remains correct.
SELECT id, length(toString(string_params)) > 0, string_params['k_409']
FROM t_shard_map_dist
PREWHERE string_params['k_400'] = 'val_400' AND id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

-- Map functions in PREWHERE, indexed `mapKeys` skip index preservation, and subcolumn skip index in PREWHERE.
SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
PREWHERE mapContainsKey(int_params, 'k_400') AND notEmpty(int_params) AND length(int_params) = 10
SETTINGS prefer_localhost_replica = 0;

SELECT id FROM t_shard_map_bf_dist
PREWHERE mapContainsKey(m, 'k2')
ORDER BY id
SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_mk';

SELECT count() FROM t_shard_map_idx_dist
PREWHERE m_subidx['k'] = 25
SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_sub';

-- Shadowed physical column `m.key_x` must not be aliased in PREWHERE; non-shadowed `m['y']` still works.
SELECT id, `m.key_x` FROM t_shard_map_shadow_dist PREWHERE m['x'] = 10 ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT id, `m.key_x` FROM t_shard_map_shadow_dist PREWHERE m['y'] = 20 ORDER BY id SETTINGS prefer_localhost_replica = 0;

-- Non-Map Tuple `getSubcolumn` in distributed PREWHERE, and FINAL + deferred PREWHERE on ReplacingMergeTree.
SELECT id FROM t_shard_map_dist PREWHERE getSubcolumn(nested, 'tag') = 't_80' ORDER BY id SETTINGS prefer_localhost_replica = 0;

SELECT id
FROM cluster('test_cluster_two_shards_localhost', view(
    SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.t_shard_map_rep FINAL PREWHERE m['a'] = 20
))
ORDER BY id
SETTINGS prefer_localhost_replica = 0, apply_prewhere_after_final = 1;

SELECT count()
FROM cluster('test_cluster_two_shards_localhost', view(
    SELECT id FROM {CLICKHOUSE_DATABASE:Identifier}.t_shard_map_rep FINAL PREWHERE m['a'] = 10
))
SETTINGS prefer_localhost_replica = 0, apply_prewhere_after_final = 1;

-- Row policy (`row_level_filter`) alone, chained with PREWHERE on a different key, and chained with PREWHERE on the same key.
CREATE TABLE t_shard_map_rls_local (id UInt64, m Map(String, String))
ENGINE = MergeTree ORDER BY id
SETTINGS
    min_bytes_for_wide_part = 0,
    serialization_info_version = 'with_types',
    map_serialization_version = 'with_buckets',
    map_serialization_version_for_zero_level_parts = 'with_buckets',
    max_buckets_in_map = 8,
    map_buckets_strategy = 'constant',
    map_buckets_min_avg_size = 0;
INSERT INTO t_shard_map_rls_local VALUES
    (1, {'k1': 'allow', 'k2': 'hit', 'k3': 's1'}),
    (2, {'k1': 'deny', 'k2': 'hit', 'k3': 's2'}),
    (3, {'k1': 'allow', 'k2': 'miss', 'k3': 's3'});
CREATE TABLE t_shard_map_rls_dist AS t_shard_map_rls_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_rls_local, id);
CREATE ROW POLICY rp_shard_map ON t_shard_map_rls_local FOR SELECT USING m['k1'] = 'allow' TO ALL;

SELECT id FROM t_shard_map_rls_dist ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT id, m['k3'] FROM t_shard_map_rls_dist PREWHERE m['k2'] = 'hit' ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT id, m['k1'] FROM t_shard_map_rls_dist PREWHERE m['k1'] != '' ORDER BY id SETTINGS prefer_localhost_replica = 0;

SELECT
    countIf(explain LIKE '%m.key_k1%') > 0,
    countIf(explain LIKE '%m.key_k2%') > 0,
    countIf(explain LIKE '%m.key_k3%') > 0
FROM (
    EXPLAIN PLAN header = 1, actions = 1
    SELECT id, m['k3'] FROM t_shard_map_rls_dist PREWHERE m['k2'] = 'hit'
    SETTINGS prefer_localhost_replica = 1
);

DROP ROW POLICY IF EXISTS rp_shard_map ON t_shard_map_rls_local;
DROP TABLE t_shard_map_rls_dist;
DROP TABLE t_shard_map_rls_local;
DROP TABLE t_shard_map_bf_dist;
DROP TABLE t_shard_map_bf_local;
DROP TABLE t_shard_map_dst_dist;
DROP TABLE t_shard_map_dst_local;
DROP TABLE t_shard_map_wide_dist;
DROP TABLE t_shard_map_wide_local;
DROP TABLE t_shard_map_idx_dist;
DROP TABLE t_shard_map_idx_local;
DROP TABLE t_shard_map_mut;
DROP TABLE t_shard_map_sum;
DROP TABLE t_shard_map_rep;
DROP TABLE t_shard_map_shadow_dist;
DROP TABLE t_shard_map_shadow_local;
DROP TABLE t_shard_map_basic;
DROP TABLE t_shard_map_dist;
DROP VIEW v_shard_map_local;
DROP TABLE t_shard_map_local;
DROP TABLE t_shard_map_dim;
