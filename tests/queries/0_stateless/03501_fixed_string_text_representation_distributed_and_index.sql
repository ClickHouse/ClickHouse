-- Tags: no-fasttest
-- no-fasttest: uses base64Encode, which is not built in the fast test.
-- FixedString(N, 'representation'): values are stored as N raw bytes and converted from/to Hex, Base64, Base64URL or Base58 text.

SELECT '-- Distributed table: both shards read the same table, so every row comes once for each shard that the query is sent to';
DROP TABLE IF EXISTS t_fs_shard_string;
DROP TABLE IF EXISTS t_fs_shard_string_dist;
CREATE TABLE t_fs_shard_string (s String) ENGINE = Memory;
CREATE TABLE t_fs_shard_string_dist AS t_fs_shard_string ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_string, cityHash64(s));
INSERT INTO t_fs_shard_string VALUES ('ABCD'), ('abcd'), ('6364');
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS FixedString(2, 'Hex')) ORDER BY s SETTINGS optimize_skip_unused_shards = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS FixedString(2, 'Hex')) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s IN (CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
DROP TABLE t_fs_shard_string_dist;
DROP TABLE t_fs_shard_string;

SELECT '-- Distributed IN list of a represented FixedString is not rewritten';
DROP TABLE IF EXISTS t_fs_shard_ids;
DROP TABLE IF EXISTS t_fs_shard_ids_dist;
CREATE TABLE t_fs_shard_ids (id FixedString(2, 'Base58')) ENGINE = Memory;
CREATE TABLE t_fs_shard_ids_dist AS t_fs_shard_ids ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_ids, cityHash64(id));
INSERT INTO t_fs_shard_ids VALUES ('11'), ('4k8'), ('4k9'), ('4kA'), ('4kB');
SELECT id FROM t_fs_shard_ids_dist WHERE id IN (CAST('4k8' AS FixedString(2, 'Base58')), CAST('4k9' AS FixedString(2, 'Base58')), CAST('4kA' AS FixedString(2, 'Base58')), CAST('4kB' AS FixedString(2, 'Base58'))) ORDER BY id SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1;
DROP TABLE t_fs_shard_ids_dist;
DROP TABLE t_fs_shard_ids;

SELECT '-- Aggregate function parameter of a represented FixedString carried by Dynamic or Variant';
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST('AKb' AS Variant(FixedString(2, 'Base58'), UInt64)), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST('ab' AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- Distributed table: a Dynamic or Variant constant of a represented FixedString is not a bound of a String key';
DROP TABLE IF EXISTS t_fs_shard_string;
DROP TABLE IF EXISTS t_fs_shard_string_dist;
CREATE TABLE t_fs_shard_string (s String) ENGINE = Memory;
CREATE TABLE t_fs_shard_string_dist AS t_fs_shard_string ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_string, cityHash64(s));
INSERT INTO t_fs_shard_string VALUES ('ABCD'), ('abcd'), ('6364');
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) ORDER BY s SETTINGS optimize_skip_unused_shards = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
DROP TABLE t_fs_shard_string_dist;
DROP TABLE t_fs_shard_string;

SELECT '-- Index analysis: nested Strings compared with represented FixedString values';
DROP TABLE IF EXISTS t_fs_index_minmax;
CREATE TABLE t_fs_index_minmax (s Array(String), m Map(String, UInt8), t Tuple(String, UInt8), v UInt64, INDEX ix_s s TYPE minmax GRANULARITY 1, INDEX ix_m m TYPE minmax GRANULARITY 1, INDEX ix_t t TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_index_minmax VALUES (['ABCD'], map('ABCD', 1), ('ABCD', 1), 1), (['abcd'], map('abcd', 1), ('abcd', 1), 2), (['6364'], map('6364', 1), ('6364', 1), 3);
SELECT s FROM t_fs_index_minmax WHERE s = [CAST('abcd' AS FixedString(2, 'Hex'))] ORDER BY s;
SELECT m FROM t_fs_index_minmax WHERE m = map(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
SELECT t FROM t_fs_index_minmax WHERE t = tuple(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
DROP TABLE t_fs_index_minmax;
DROP TABLE IF EXISTS t_fs_index_key;
CREATE TABLE t_fs_index_key (s Array(String), v UInt64) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO t_fs_index_key VALUES (['ABCD'], 1), (['6364'], 2), (['abcd'], 3), (['ef01'], 4);
SELECT s FROM t_fs_index_key WHERE s = [CAST('abcd' AS FixedString(2, 'Hex'))] ORDER BY v;
SELECT s FROM t_fs_index_key WHERE s IN ([CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
DROP TABLE t_fs_index_key;

SELECT '-- Index, primary key and partition analysis: IN, ORDER BY and carriers with nested Strings';
DROP TABLE IF EXISTS t_fs_nested_minmax;
DROP TABLE IF EXISTS t_fs_nested_key;
DROP TABLE IF EXISTS t_fs_nested_partition;
CREATE TABLE t_fs_nested_minmax (c Array(String), v UInt64, INDEX ix c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
CREATE TABLE t_fs_nested_key (c Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY (c, v) SETTINGS index_granularity = 1;
CREATE TABLE t_fs_nested_partition (c Tuple(String, UInt8), v UInt64) ENGINE = MergeTree PARTITION BY c ORDER BY v;
INSERT INTO t_fs_nested_minmax VALUES (['ABCD'], 1), (['abcd'], 2), (['6364'], 3);
INSERT INTO t_fs_nested_key VALUES (map('ABCD', 1), 1), (map('abcd', 1), 2), (map('6364', 1), 3);
INSERT INTO t_fs_nested_partition VALUES (('ABCD', 1), 1), (('abcd', 1), 2), (('6364', 1), 3);
SELECT v FROM t_fs_nested_minmax WHERE c IN ([CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
SELECT v FROM t_fs_nested_minmax WHERE c IN (SELECT [CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
SELECT v FROM t_fs_nested_key WHERE c = map(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
SELECT v FROM t_fs_nested_key WHERE c IN (map(CAST('abcd' AS FixedString(2, 'Hex')), 1)) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c IN (tuple(CAST('abcd' AS FixedString(2, 'Hex')), 1)) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c = tuple(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), 1) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c = tuple(CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)), 1) ORDER BY v;
CREATE TABLE t_fs_hex_partition (c Tuple(FixedString(2, 'Hex'), UInt8), v UInt64) ENGINE = MergeTree PARTITION BY c ORDER BY v;
INSERT INTO t_fs_hex_partition VALUES (('abcd', 1), 1), (('6364', 1), 2);
SELECT v FROM t_fs_hex_partition WHERE c = tuple(CAST('ABCD' AS Dynamic), 1) ORDER BY v;
SELECT v FROM t_fs_hex_partition WHERE c = tuple(CAST('abcd' AS Variant(String, UInt64)), 1) ORDER BY v;
DROP TABLE t_fs_hex_partition;
DROP TABLE t_fs_nested_minmax;
DROP TABLE t_fs_nested_key;
DROP TABLE t_fs_nested_partition;

SELECT '-- Distributed IN list of Map keys carried by Dynamic is not rewritten';
DROP TABLE IF EXISTS t_fs_shard_map;
DROP TABLE IF EXISTS t_fs_shard_map_dist;
CREATE TABLE t_fs_shard_map (c Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE t_fs_shard_map_dist AS t_fs_shard_map ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_map, cityHash64(c));
INSERT INTO t_fs_shard_map VALUES (map('ABCD', 1), 1), (map('abcd', 1), 2);
SELECT DISTINCT v FROM t_fs_shard_map_dist WHERE c IN (map(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), 1), map(CAST(CAST('6364' AS FixedString(2, 'Hex')) AS Dynamic), 1)) ORDER BY v SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1;
DROP TABLE t_fs_shard_map_dist;
DROP TABLE t_fs_shard_map;

SELECT '-- A bloom filter index on Map keys or values does not skip the rows matched by a decoded value';
DROP TABLE IF EXISTS t_fs_bloom_map_values;
DROP TABLE IF EXISTS t_fs_bloom_map_keys;
CREATE TABLE t_fs_bloom_map_values (m Map(String, FixedString(2, 'Hex')), v UInt64, INDEX idx mapValues(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
CREATE TABLE t_fs_bloom_map_keys (m Map(String, UInt8), v UInt64, INDEX idx mapKeys(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_map_values VALUES (map('k', CAST('abcd' AS FixedString(2, 'Hex'))), 1), (map('k', CAST('6364' AS FixedString(2, 'Hex'))), 2);
INSERT INTO t_fs_bloom_map_keys VALUES (map('abcd', 1), 1), (map('ABCD', 1), 2), (map('ef01', 1), 3);
SELECT v FROM t_fs_bloom_map_values WHERE m['k'] = 'ABCD' ORDER BY v;
SELECT v FROM t_fs_bloom_map_values WHERE m['k'] = 'abcd' ORDER BY v SETTINGS use_skip_indexes = 0;
SELECT v FROM t_fs_bloom_map_keys WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v;
SELECT v FROM t_fs_bloom_map_keys WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_map_values;
DROP TABLE t_fs_bloom_map_keys;

SELECT '-- A bloom filter index of a represented column does not decode the bytes of a Dynamic constant';
DROP TABLE IF EXISTS t_fs_bloom_dynamic;
CREATE TABLE t_fs_bloom_dynamic (id FixedString(1, 'Base58'), v UInt64, INDEX idx id TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_dynamic VALUES (CAST('A' AS FixedString(1, 'Base58')), 1), (CAST('B' AS FixedString(1, 'Base58')), 2);
SELECT v FROM t_fs_bloom_dynamic WHERE id = CAST(CAST('A' AS FixedString(1, 'Base58')) AS Dynamic) ORDER BY v;
SELECT v FROM t_fs_bloom_dynamic WHERE id = CAST(CAST('A' AS FixedString(1, 'Base58')) AS Dynamic) ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_dynamic;

SELECT '-- has of a Map key is the same as mapContains, also for the NULL rows of a String';
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT has(m, x), mapContains(m, x);
WITH map(CAST('abcd' AS FixedString(2, 'Hex')), 7) AS m SELECT s, has(m, s), mapContains(m, s) FROM (SELECT arrayJoin(['ABCD', NULL, 'abcd'])::Nullable(String) AS s) ORDER BY s;

SELECT '-- if with a constant condition fails on an invalid text like if with a column condition';
SELECT if(1, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('zz')); -- { serverError INCORRECT_DATA }
SELECT if(materialize(1), s, CAST('6162' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('zz')); -- { serverError INCORRECT_DATA }

SELECT '-- A parameter of an aggregate function is the text of a represented value held by a Dynamic that stores it in the shared variant';
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic(max_types = 0)), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- A Map key lookup by a represented constant is not rewritten to a key subcolumn';
DROP TABLE IF EXISTS t_fs_map_buckets;
CREATE TABLE t_fs_map_buckets (m Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_fs_map_buckets VALUES (map('abcd', 1), 1), (map('ABCD', 1), 2), (map('ef01', 1), 3);
SELECT v FROM t_fs_map_buckets WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v;
SELECT v FROM t_fs_map_buckets WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v SETTINGS optimize_functions_to_subcolumns = 0;
SELECT v FROM t_fs_map_buckets WHERE mapContains(m, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v;
SELECT v FROM t_fs_map_buckets WHERE mapContains(m, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_fs_map_buckets;

SELECT '-- A bloom filter index of bucketed Map values does not skip the rows matched by a decoded value';
DROP TABLE IF EXISTS t_fs_bloom_map_buckets;
CREATE TABLE t_fs_bloom_map_buckets (m Map(String, FixedString(2, 'Hex')), v UInt64, INDEX idx mapValues(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1, map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_fs_bloom_map_buckets VALUES (map('k', CAST('abcd' AS FixedString(2, 'Hex'))), 1), (map('k', CAST('6364' AS FixedString(2, 'Hex'))), 2);
SELECT v FROM t_fs_bloom_map_buckets WHERE m['k'] = 'ABCD' ORDER BY v;
SELECT v FROM t_fs_bloom_map_buckets WHERE m['k'] = 'abcd' ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_map_buckets;

SELECT '-- A NULL tuple compared null-safe with a String tuple does not parse the String';
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))), tuple('zz'));
SELECT isNotDistinctFrom(tuple('zz'), CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))));
SELECT isDistinctFrom(CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))), tuple('zz'));
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(FixedString(2, 'Hex'))), 'zz');
SELECT isNotDistinctFrom(tuple(CAST('6162' AS FixedString(2, 'Hex'))), arrayJoin([tuple('6162'), NULL]));

SELECT '-- A represented value inside an Array held by a Dynamic keeps its text';
SELECT groupArrayInsertAt([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)], 2)([CAST('zz' AS FixedString(2, 'Base58'))], 1);
SELECT groupArrayInsertAt(map('k', CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(map('k', CAST('AKb' AS FixedString(2, 'Base58'))), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(tuple(CAST('AKb' AS FixedString(2, 'Base58')), [map('k', CAST('AKb' AS FixedString(2, 'Base58')))]), 2)(tuple(CAST('zz' AS FixedString(2, 'Base58')), [map('k', CAST('zz' AS FixedString(2, 'Base58')))]), 1);
SELECT * FROM values('v Array(String)', [CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)]);
SELECT CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Array(String));
SELECT * FROM values('v Tuple(String, UInt8)', (CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), 1));
SELECT * FROM values('v Array(String)', [CAST(CAST('abc' AS String) AS Dynamic), CAST(5 AS Dynamic)]);

SELECT '-- sumMapFiltered matches the represented keys by their bytes';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered([x])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered(['6162'])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered(['6364'])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFilteredWithOverflow([x])([x], [toUInt64(1)]);
WITH toFixedString('ab', 2) AS x SELECT sumMapFiltered([x])([x], [toUInt64(1)]);

SELECT '-- A Map lookup by a nullable represented key does not parse the keys of the NULL rows';
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, NULL, CAST('abcd' AS FixedString(2, 'Hex')))] FROM numbers(2);
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, NULL, CAST('ABCD' AS FixedString(2, 'Hex')))] FROM numbers(2);
SELECT map('zz', 7)[CAST(NULL AS Nullable(FixedString(2, 'Hex')))];
SELECT map('zz', 7)[CAST('zz' AS Nullable(String))];
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, 'zz', 'ABCD')::Nullable(String)] FROM numbers(2);
