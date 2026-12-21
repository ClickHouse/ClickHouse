SET optimize_functions_to_subcolumns = 1;
SET enable_parallel_replicas = 0;
SET parallel_replicas_plan_based = 0;
SET serialize_query_plan = 0;
SET make_distributed_plan = 0;
SET optimize_skip_unused_shards = 0;
SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_shard_map_local;
DROP TABLE IF EXISTS t_shard_map_dist;
DROP TABLE IF EXISTS t_shard_map_dim;
DROP TABLE IF EXISTS t_shard_map_shadow_local;
DROP TABLE IF EXISTS t_shard_map_shadow_dist;
DROP TABLE IF EXISTS t_shard_map_idx_local;
DROP TABLE IF EXISTS t_shard_map_idx_dist;

CREATE TABLE t_shard_map_local
(
    event UInt32,
    id UInt64,
    id_plus_one UInt64 ALIAS id + 1,
    m_alias Map(String, Int64) ALIAS int_params,
    string_params Map(String, LowCardinality(Nullable(String))),
    int_params Map(String, Int64),
    num_params Map(Int64, String),
    fs_params Map(FixedString(4), Int64),
    enum_params Map(Enum8('a' = 1, 'b' = 2, 'c' = 3), Int64),
    lc_params Map(LowCardinality(String), Int64),
    nested Tuple(tag String, m Map(String, Int64))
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
    map(toFixedString('ab\0\0', 4), toInt64(10 + number), toFixedString('abcd', 4), toInt64(20 + number)) AS fs_params,
    map(CAST('a', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), toInt64(number), CAST('c', 'Enum8(\'a\' = 1, \'b\' = 2, \'c\' = 3)'), toInt64(number * 2)) AS enum_params,
    map(CAST('lc_hit', 'LowCardinality(String)'), toInt64(number + 7), CAST('lc_other', 'LowCardinality(String)'), toInt64(1)) AS lc_params,
    tuple(concat('t_', toString(number)), map('nk', toInt64(number + 100), 'other', toInt64(1))) AS nested
FROM numbers(200);

CREATE TABLE t_shard_map_dist AS t_shard_map_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_local, id);

CREATE TABLE t_shard_map_dim (id UInt64, label String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_shard_map_dim VALUES (80, 'hit_80'), (82, 'hit_82');

SELECT '--- 1. Distributed agg + filter (prefer_localhost_replica = 0 and 1) ---';
SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_agg_r0';
SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1, log_comment = 'shard_map_agg_r1';

-- Verify local shard plan (prefer_localhost_replica = 1) reads key subcolumns without reading full Maps.
SELECT
    countIf(explain LIKE '%string_params.key_k_400%') > 0,
    countIf(explain LIKE '%int_params.key_k_400%') > 0
FROM (
    EXPLAIN PLAN header = 1, actions = 1
    SELECT count(), sum(int_params['k_400']) FROM t_shard_map_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1
);

SELECT '--- 2. cluster(), PREWHERE, GROUP BY/HAVING, ORDER BY/LIMIT, window, alias, unrelated ALIAS ---';
SELECT count(), sum(int_params['k_400'])
FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_local)
WHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_cluster';

SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
PREWHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_prewhere';

SELECT a.string_params['k_400'] AS v, count(), sum(a.id_plus_one)
FROM t_shard_map_dist AS a
WHERE a.string_params['k_400'] IS NOT NULL
GROUP BY v
HAVING v = 'val_400'
ORDER BY v
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_groupby_alias';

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

SELECT '--- 3. Non-String keys, FixedString length check, Enum, LowCardinality, Tuple-nested Map ---';
SELECT
    id,
    num_params[-5],
    num_params[42],
    fs_params[toFixedString('ab\0\0', 4)],
    fs_params['abcd'],
    fs_params['ab'],
    enum_params['a'],
    enum_params[3],
    enum_params[99],
    lc_params['lc_hit'],
    nested.m['nk']
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_non_string';

SELECT
    id,
    num_params[-5],
    num_params[42],
    fs_params[toFixedString('ab\0\0', 4)],
    fs_params['abcd'],
    fs_params['ab'],
    enum_params['a'],
    enum_params[3],
    enum_params[99],
    lc_params['lc_hit'],
    nested.m['nk']
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, optimize_functions_to_subcolumns = 0;

SELECT id, enum_params['a'], enum_params[3]
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_enum_only';

SELECT '--- 4. Uncorrelated subqueries, lambdas, anti-double-read, ALIAS over Map, FINAL, opt=0 ---';
SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
WHERE id IN (SELECT id FROM t_shard_map_dim) AND string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_in_subquery';

SELECT id, string_params['k_400'], arrayMap(x -> x + int_params['k_400'], [1, 2])
FROM t_shard_map_dist
WHERE string_params['k_400'] = 'val_400'
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_lambda_capture';

-- Full Map read alongside lookup must NOT double-read both `int_params` and `int_params.key_k_400`.
SELECT id, int_params['k_400'], length(int_params)
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_full_read';

-- Full Tuple read alongside `nested.m['nk']` must NOT double-read `nested.m.key_nk`.
SELECT id, nested.m['nk'], nested.tag, nested
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_full_tuple';

-- ALIAS column referencing `int_params` alongside `int_params['k_400']` must NOT double-read.
SELECT id, m_alias['k_400'], int_params['k_400']
FROM t_shard_map_dist
WHERE id = 80
ORDER BY id
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_alias_on_map';

-- `optimize_functions_to_subcolumns = 0` disables shard substitution.
SELECT count(), sum(int_params['k_400'])
FROM t_shard_map_dist
WHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0, optimize_functions_to_subcolumns = 0, log_comment = 'shard_map_opt_off';

SELECT '--- 5. Masked secret constant must NOT leak into shard columns ---';
SELECT count()
FROM t_shard_map_dist
WHERE encrypt('aes-128-ecb', '0123456789abcdef', ifNull(string_params['SUPER_SECRET_KEY'], '0123456789abcdef')) != ''
  AND id = 80
SETTINGS prefer_localhost_replica = 0, log_comment = 'shard_map_secret';

SELECT '--- 6. Shadowed physical column `m.key_x` must NOT be substituted for `m[x]` ---';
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

SELECT id, m['x'], m['y'], `m.key_x`
FROM t_shard_map_shadow_dist
ORDER BY id
SETTINGS prefer_localhost_replica = 0;

SELECT '--- 7. Skip index on parent Map vs subcolumn `m.key_k` ---';
CREATE TABLE t_shard_map_idx_local
(
    id UInt64,
    m_indexed Map(String, Int64),
    m_subidx Map(String, Int64),
    m_proj Map(String, Int64),
    INDEX idx_parent m_indexed['k'] TYPE minmax GRANULARITY 1,
    INDEX idx_sub m_subidx.key_k TYPE minmax GRANULARITY 1,
    PROJECTION p_agg (SELECT m_proj['k'], count() GROUP BY m_proj['k'])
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
INSERT INTO t_shard_map_idx_local SELECT number, map('k', toInt64(number)), map('k', toInt64(number)), map('k', toInt64(number % 4)) FROM numbers(40);
CREATE TABLE t_shard_map_idx_dist AS t_shard_map_idx_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_shard_map_idx_local, id);

SELECT count() FROM t_shard_map_idx_dist WHERE m_indexed['k'] = 25
SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_parent';
SELECT count() FROM t_shard_map_idx_dist WHERE m_subidx['k'] = 25
SETTINGS prefer_localhost_replica = 0, force_data_skipping_indices = 'idx_sub', log_comment = 'shard_map_subidx';
-- Aggregate query preserves projection eligibility; non-aggregate query still substitutes `m_proj.key_k`.
SELECT m_proj['k'], count() FROM t_shard_map_idx_dist GROUP BY m_proj['k'] ORDER BY m_proj['k']
SETTINGS prefer_localhost_replica = 0, optimize_use_projections = 1, force_optimize_projection = 1;
SELECT id, m_proj['k'] FROM t_shard_map_idx_dist WHERE id = 5 ORDER BY id
SETTINGS prefer_localhost_replica = 0, optimize_use_projections = 1, log_comment = 'shard_map_proj_nonagg';

SELECT '--- 8. Verify shard-side query_log column reads ---';
SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.string_params.key_k_400'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.string_params'))),
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.int_params.key_k_400'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.int_params')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment IN (
      'shard_map_agg_r0',
      'shard_map_cluster',
      'shard_map_prewhere',
      'shard_map_in_subquery',
      'shard_map_opt_off'
  )
GROUP BY log_comment
ORDER BY log_comment;

-- Check unrelated ALIAS query (`shard_map_groupby_alias`), lambda capture, full reads, and non-String keys.
SELECT
    log_comment,
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.string_params.key_k_400'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.string_params'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.int_params.key_k_400'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.nested.m.key_nk')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment IN (
      'shard_map_groupby_alias',
      'shard_map_lambda_capture',
      'shard_map_full_read',
      'shard_map_full_tuple',
      'shard_map_alias_on_map'
  )
GROUP BY log_comment
ORDER BY log_comment;

-- Verify non-String keys + Tuple leaf substituted cleanly (`num_params`, `enum_params`, `lc_params`, `nested.m`),
-- while `fs_params` fell back to full column because `fs_params['ab']` is not a valid FixedString(4) literal.
SELECT
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.num_params.key_-5'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.num_params'))),
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.lc_params.key_lc_hit'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.lc_params'))),
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.nested.m.key_nk'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.nested')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment = 'shard_map_non_string';

-- Verify Enum keys substituted cleanly when all uses are valid enum elements.
SELECT
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.enum_params.key_a'))),
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.enum_params.key_c'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_local.enum_params')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment = 'shard_map_enum_only';

-- Verify secret never appeared in secondary query columns.
SELECT count()
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment = 'shard_map_secret'
  AND arrayExists(c -> c LIKE '%SUPER_SECRET_KEY%', columns);

-- Verify subcolumn skip index query substituted `m_subidx.key_k`.
SELECT
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_idx_local.m_subidx.key_k'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_idx_local.m_subidx')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_idx_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment = 'shard_map_subidx';

-- Verify non-aggregate query over table with aggregate projection still substitutes `m_proj.key_k`.
SELECT
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_idx_local.m_proj.key_k'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_shard_map_idx_local.m_proj')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_shard_map_idx_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment = 'shard_map_proj_nonagg';

DROP TABLE t_shard_map_idx_dist;
DROP TABLE t_shard_map_idx_local;
DROP TABLE t_shard_map_shadow_dist;
DROP TABLE t_shard_map_shadow_local;
DROP TABLE t_shard_map_dist;
DROP TABLE t_shard_map_local;
DROP TABLE t_shard_map_dim;
