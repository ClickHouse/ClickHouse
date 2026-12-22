-- Tags: distributed

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET optimize_functions_to_subcolumns = 1;
SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS t_dist_local;
DROP TABLE IF EXISTS t_dist;
DROP TABLE IF EXISTS t_dim;

CREATE TABLE t_dist_local
(
    event UInt32,
    id UInt64,
    string_params Map(String, LowCardinality(Nullable(String))),
    int_params Map(String, Int64)
)
ENGINE = MergeTree
ORDER BY (event, id)
SETTINGS
    index_granularity = 20,
    index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0,
    replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
    map_normalize_keys = 1;

-- 20 granules (400 rows); each event e in 0..19 has 100 distinct keys k_{e*100..e*100+99}.
-- Key k_400 appears ONLY in granule 4 (rows id 80 and 90).
INSERT INTO t_dist_local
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
    ) AS int_params
FROM numbers(400);

CREATE TABLE t_dist AS t_dist_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_dist_local, id);

CREATE TABLE t_dim (id UInt64, label String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_dim VALUES (80, 'hit_80'), (82, 'hit_82');

SELECT '--- 1. Distributed agg + filter (prefer_localhost_replica = 0 and 1) ---';
SELECT count(), sum(int_params['k_400']) FROM t_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 0, log_comment = 'key_index_dist_agg_r0';
SELECT count(), sum(int_params['k_400']) FROM t_dist WHERE string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 1, log_comment = 'key_index_dist_agg_r1';

SELECT '--- 2. Distributed absent key + mapContains + ORDER BY LIMIT + window ---';
SELECT count() FROM t_dist WHERE string_params['k_nonexistent'] = 'x' SETTINGS prefer_localhost_replica = 0;
SELECT count() FROM t_dist WHERE mapContains(string_params, 'k_400') SETTINGS prefer_localhost_replica = 0;
SELECT id, string_params['k_400'] FROM t_dist WHERE string_params['k_400'] = 'val_400' ORDER BY id LIMIT 4 SETTINGS prefer_localhost_replica = 0;
SELECT id, string_params['k_400'], row_number() OVER (ORDER BY id) AS rn FROM t_dist WHERE string_params['k_400'] = 'val_400' ORDER BY id, rn SETTINGS prefer_localhost_replica = 0;

SELECT '--- 3. cluster() table function ---';
SELECT count(), sum(int_params['k_400'])
FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_dist_local)
WHERE string_params['k_400'] = 'val_400'
SETTINGS prefer_localhost_replica = 0;

SELECT count()
FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_dist_local)
WHERE mapContains(string_params, 'k_400')
SETTINGS prefer_localhost_replica = 0;

SELECT '--- 4. JOINs (Distributed left, Distributed right, GLOBAL JOIN, cluster right) ---';
SELECT a.id, a.string_params['k_400'], b.label FROM t_dist AS a JOIN t_dim AS b ON a.id = b.id ORDER BY a.id SETTINGS prefer_localhost_replica = 0;
SELECT b.id, b.string_params['k_400'], a.label FROM t_dim AS a JOIN t_dist AS b ON a.id = b.id ORDER BY b.id SETTINGS prefer_localhost_replica = 0;
SELECT a.id, a.string_params['k_400'], b.int_params['k_400'] FROM t_dist AS a GLOBAL JOIN t_dist AS b ON a.id = b.id WHERE a.id = 80 ORDER BY a.id SETTINGS prefer_localhost_replica = 0, optimize_skip_unused_shards = 0;
SELECT b.id, b.string_params['k_400'], a.label
FROM t_dim AS a JOIN cluster('test_cluster_two_shards_localhost', currentDatabase(), t_dist_local) AS b ON a.id = b.id
ORDER BY b.id SETTINGS prefer_localhost_replica = 0;

SELECT '--- 5. Regression guard #108874: user skip index on mapKeys works via local, cluster(), Distributed ---';
CREATE TABLE t_dist_basic_local AS t_dist_local ENGINE = MergeTree ORDER BY (event, id)
SETTINGS index_granularity = 20, map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic',
    materialize_skip_indexes_on_insert = 1;
ALTER TABLE t_dist_basic_local ADD INDEX idx_keys mapKeys(string_params) TYPE bloom_filter GRANULARITY 1;
INSERT INTO t_dist_basic_local SELECT * FROM t_dist_local;
CREATE TABLE t_dist_basic AS t_dist_basic_local
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_dist_basic_local, id);
SELECT count() FROM t_dist_basic_local WHERE has(mapKeys(string_params), 'k_400')
    SETTINGS force_data_skipping_indices = 'idx_keys';
SELECT count() FROM cluster('test_cluster_two_shards_localhost', currentDatabase(), t_dist_basic_local) WHERE has(mapKeys(string_params), 'k_400')
    SETTINGS force_data_skipping_indices = 'idx_keys', prefer_localhost_replica = 0;
SELECT count() FROM t_dist_basic WHERE has(mapKeys(string_params), 'k_400')
    SETTINGS force_data_skipping_indices = 'idx_keys', prefer_localhost_replica = 0;
DROP TABLE t_dist_basic;
DROP TABLE t_dist_basic_local;

SELECT '--- 5b. Distributed uncorrelated subqueries (IN / UNION ALL) and lambdas ---';
SELECT count(), sum(int_params['k_400']) FROM t_dist WHERE id IN (SELECT id FROM t_dim) AND string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 0, log_comment = 'key_index_dist_in_subquery';
SELECT count(), sum(int_params['k_400']) FROM t_dist WHERE id IN (SELECT id FROM t_dim WHERE id = 80 UNION ALL SELECT toUInt64(90)) AND string_params['k_400'] = 'val_400'
    SETTINGS prefer_localhost_replica = 0, log_comment = 'key_index_dist_union_subquery';
SELECT count(), sum(int_params['k_400']) FROM t_dist WHERE string_params['k_400'] = 'val_400' AND arrayExists(x -> x = 'val_400', [ifNull(string_params['k_400'], '')])
    SETTINGS prefer_localhost_replica = 0, optimize_rewrite_array_exists_to_has = 0, log_comment = 'key_index_dist_lambda';
SELECT id, string_params['k_400'], arrayMap(x -> x + int_params['k_400'], [1, 2]) FROM t_dist WHERE string_params['k_400'] = 'val_400' ORDER BY id
    SETTINGS prefer_localhost_replica = 0, log_comment = 'key_index_dist_lambda_capture';
WITH int_params['k_400'] AS v SELECT id, v, arrayMap(x -> x + v, [1]) FROM t_dist WHERE string_params['k_400'] = 'val_400' ORDER BY id
    SETTINGS prefer_localhost_replica = 0;

SELECT '--- 6. Verify shard-side subcolumn rewrite via query_log ---';
SYSTEM FLUSH LOGS query_log;
SELECT
    log_comment,
    count() >= 1,
    min(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_dist_local.string_params.key_k_400'))),
    max(has(arrayMap(c -> replaceAll(c, char(96), ''), columns), concat(currentDatabase(), '.t_dist_local.string_params')))
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query_kind = 'Select'
  AND NOT is_initial_query
  AND has(tables, concat(currentDatabase(), '.t_dist_local'))
  AND (current_database = currentDatabase() OR has(databases, currentDatabase()))
  AND log_comment IN (
      'key_index_dist_in_subquery',
      'key_index_dist_union_subquery',
      'key_index_dist_lambda',
      'key_index_dist_lambda_capture'
  )
GROUP BY log_comment
ORDER BY log_comment;

SELECT '--- 7. Cross-type Map subcolumns over Remote / Distributed MaterializedView and Buffer ---';

DROP TABLE IF EXISTS t_remote_mv;
DROP TABLE IF EXISTS t_remote_buf;
DROP TABLE IF EXISTS t_remote_dist;
DROP TABLE IF EXISTS t_remote_target;
DROP TABLE IF EXISTS t_remote_src;

CREATE TABLE t_remote_src (id UInt8, m Map(UInt32, UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_remote_src VALUES (1, {1: 7}), (2, {2: 9});

CREATE TABLE t_remote_target (id UInt8, m Map(UInt32, UInt8))
ENGINE = Remote('127.0.0.1', currentDatabase(), t_remote_src);

CREATE MATERIALIZED VIEW t_remote_mv TO t_remote_target
(id UInt8, m Map(String, UInt8))
AS SELECT toUInt8(0) AS id, CAST(map(), 'Map(String, UInt8)') AS m;

SELECT 'mv_remote_subcol', id, m.exists_01, m.exists_1, m.key_01, m.key_1
FROM t_remote_mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'mv_remote_where', id, m.key_1
FROM t_remote_mv WHERE m.exists_01 = 0 AND m.exists_1 = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT 'mv_remote_agg', count(), sum(m.exists_01), sum(m.exists_1), sum(m.key_1)
FROM t_remote_mv SETTINGS optimize_functions_to_subcolumns = 0;

CREATE TABLE t_remote_dist (id UInt8, m Map(UInt32, UInt8))
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_remote_src, id);

CREATE TABLE t_remote_buf (id UInt8, m Map(String, UInt8))
ENGINE = Buffer(currentDatabase(), t_remote_dist, 1, 10000, 10000, 1000000, 1000000, 10000000, 10000000);

INSERT INTO t_remote_buf VALUES (3, {'01': 55});

SELECT 'buf_dist_subcol', id, m.exists_01, m.exists_1, m.key_01, m.key_1
FROM t_remote_buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'buf_dist_where', id, m.key_1
FROM t_remote_buf WHERE m.exists_01 = 0 AND m.exists_1 = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'buf_dist_agg', count(), sum(m.exists_01), sum(m.exists_1), sum(m.key_1)
FROM t_remote_buf SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

DROP TABLE t_remote_buf SETTINGS send_logs_level = 'error';
DROP TABLE t_remote_dist;
DROP TABLE t_remote_mv;
DROP TABLE t_remote_target;
DROP TABLE t_remote_src;

SELECT '--- 8. Cross-type Map subcolumns after ARRAY JOIN / getSubcolumn over Remote / Distributed MV, Buffer, Merge ---';

DROP TABLE IF EXISTS t_remote_arr_mv;
DROP TABLE IF EXISTS t_remote_arr_buf;
DROP TABLE IF EXISTS t_remote_arr_dist;
DROP TABLE IF EXISTS t_remote_arr_target;
DROP TABLE IF EXISTS t_remote_arr_src;

CREATE TABLE t_remote_arr_src (id UInt8, m Map(UInt32, UInt8), a Array(Map(UInt32, UInt8))) ENGINE = Memory;
INSERT INTO t_remote_arr_src VALUES (1, {1: 7}, [{1: 7}]), (2, {2: 9}, [{2: 9}]);

CREATE TABLE t_remote_arr_target (id UInt8, m Map(UInt32, UInt8), a Array(Map(UInt32, UInt8)))
ENGINE = Remote('127.0.0.1', currentDatabase(), t_remote_arr_src);

CREATE MATERIALIZED VIEW t_remote_arr_mv TO t_remote_arr_target
(id UInt8, m Map(String, UInt8), a Array(Map(String, UInt8)))
AS SELECT toUInt8(0) AS id, CAST(map(), 'Map(String, UInt8)') AS m, CAST([], 'Array(Map(String, UInt8))') AS a;

SELECT 'mv_arr_join_r0', id, a, a.exists_01, a.exists_1, a.key_01, a.key_1
FROM t_remote_arr_mv ARRAY JOIN a ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'mv_arr_join_r1', id, a, a.exists_01, a.exists_1, a.key_01, a.key_1
FROM t_remote_arr_mv ARRAY JOIN a ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 1;

SELECT 'mv_arr_join_where', id, a.key_1
FROM t_remote_arr_mv ARRAY JOIN a
WHERE a.exists_01 = 0 AND a.exists_1 = 1
ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'mv_arr_join_agg', count(), sum(a.exists_01), sum(a.exists_1), sum(a.key_1)
FROM t_remote_arr_mv ARRAY JOIN a
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'mv_arr_join_groupby', a.exists_01, count()
FROM t_remote_arr_mv ARRAY JOIN a
GROUP BY a.exists_01 ORDER BY a.exists_01
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'mv_arr_elem_getsubcol', id, getSubcolumn(a[1], 'exists_01'), getSubcolumn(a[1], 'exists_1')
FROM t_remote_arr_mv ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

SELECT 'mv_mixed_col_and_arr_join', id, m.exists_01, m.exists_1, a, a.exists_01, a.exists_1
FROM t_remote_arr_mv ARRAY JOIN a ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

CREATE TABLE t_remote_arr_dist (id UInt8, m Map(UInt32, UInt8), a Array(Map(UInt32, UInt8)))
ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), t_remote_arr_src, id);

CREATE TABLE t_remote_arr_buf (id UInt8, m Map(String, UInt8), a Array(Map(String, UInt8)))
ENGINE = Buffer(currentDatabase(), t_remote_arr_dist, 1, 10000, 10000, 1000000, 1000000, 10000000, 10000000);

INSERT INTO t_remote_arr_buf VALUES (3, {'01': 55}, [{'01': 55}]);

SELECT 'buf_arr_join_r0', id, a, a.exists_01, a.exists_1, a.key_01, a.key_1
FROM t_remote_arr_buf ARRAY JOIN a ORDER BY id
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0, send_logs_level = 'error';

SELECT 'buf_arr_join_agg', count(), sum(a.exists_01), sum(a.exists_1), sum(a.key_1)
FROM t_remote_arr_buf ARRAY JOIN a
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0, send_logs_level = 'error';

DROP TABLE t_remote_arr_buf SETTINGS send_logs_level = 'error';
DROP TABLE t_remote_arr_dist;
DROP TABLE t_remote_arr_mv;
DROP TABLE t_remote_arr_target;
DROP TABLE t_remote_arr_src;

DROP TABLE IF EXISTS t_remote_tz_merge;
DROP TABLE IF EXISTS t_remote_tz_target;
DROP TABLE IF EXISTS t_remote_tz_src;

CREATE TABLE t_remote_tz_src (id UInt8, a Array(Map(DateTime('UTC'), UInt8))) ENGINE = Memory;
INSERT INTO t_remote_tz_src VALUES (1, [map(toDateTime('2020-01-01 00:00:00', 'UTC'), 7)]);

CREATE TABLE t_remote_tz_target (id UInt8, a Array(Map(DateTime('UTC'), UInt8)))
ENGINE = Remote('127.0.0.1', currentDatabase(), t_remote_tz_src);

CREATE TABLE t_remote_tz_merge (id UInt8, a Array(Map(DateTime('Asia/Shanghai'), UInt8)))
ENGINE = Merge(currentDatabase(), '^t_remote_tz_target$');

SELECT 'merge_tz_getsubcol',
    getSubcolumn(a[1], 'exists_2020-01-01 08:00:00'),
    getSubcolumn(a[1], 'exists_2020-01-01 00:00:00')
FROM t_remote_tz_merge
SETTINGS optimize_functions_to_subcolumns = 0, prefer_localhost_replica = 0;

DROP TABLE t_remote_tz_merge;
DROP TABLE t_remote_tz_target;
DROP TABLE t_remote_tz_src;

DROP TABLE t_dist;
DROP TABLE t_dist_local;
DROP TABLE t_dim;
