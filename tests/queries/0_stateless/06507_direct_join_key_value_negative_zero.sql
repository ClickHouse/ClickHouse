-- Tags: no-fasttest, no-ordinary-database, use-rocksdb
-- Tag no-ordinary-database: KeeperMap doesn't support Ordinary database
-- Tag no-fasttest: In fasttest, ENABLE_LIBRARIES=0, so rocksdb engine is not enabled by default

-- `-0.` and `0.` are equal but are stored as different keys, so a direct join has to find both rows, like the hash join does.

SET join_algorithm = 'direct', join_use_nulls = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS kv_left;
CREATE TABLE kv_left (k Nullable(Float64)) ENGINE = Memory;
INSERT INTO kv_left VALUES (1.), (0.), (2.), (-0.), (NULL);

DROP TABLE IF EXISTS kv_both;
CREATE TABLE kv_both (k Float64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_both VALUES (0., 'positive'), (-0., 'negative'), (1., 'one');

SELECT 'INNER', toString(l.k), toString(r.k), v FROM kv_left AS l INNER JOIN kv_both AS r ON l.k = r.k ORDER BY ALL;
SELECT 'LEFT', toString(l.k), toString(r.k), v FROM kv_left AS l LEFT JOIN kv_both AS r ON l.k = r.k ORDER BY ALL;
SELECT 'LEFT, join_use_nulls', toString(l.k), toString(r.k), v FROM kv_left AS l LEFT JOIN kv_both AS r ON l.k = r.k ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT 'LEFT ANTI', toString(l.k) FROM kv_left AS l LEFT ANTI JOIN kv_both AS r ON l.k = r.k ORDER BY ALL;
-- Which of the two stored zeros is joined is not defined.
SELECT 'LEFT SEMI', toString(l.k), v != '' FROM kv_left AS l LEFT SEMI JOIN kv_both AS r ON l.k = r.k ORDER BY ALL;
SELECT 'LEFT ANY', toString(l.k), v != '' FROM kv_left AS l LEFT ANY JOIN kv_both AS r ON l.k = r.k ORDER BY ALL;

DROP TABLE IF EXISTS kv_positive;
CREATE TABLE kv_positive (k Float64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_positive VALUES (0., 'positive');
SELECT 'only 0. is stored', v FROM (SELECT -0. AS k) AS l INNER JOIN kv_positive AS r ON l.k = r.k;

DROP TABLE IF EXISTS kv_float32;
CREATE TABLE kv_float32 (k Float32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_float32 VALUES (0.), (-0.);
SELECT 'Float32', count() FROM (SELECT -0.::Float32 AS k) AS l INNER JOIN kv_float32 AS r ON l.k = r.k;

DROP TABLE IF EXISTS kv_bfloat16;
CREATE TABLE kv_bfloat16 (k BFloat16) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_bfloat16 VALUES (0.), (-0.);
SELECT 'BFloat16', count() FROM (SELECT -0.::BFloat16 AS k) AS l INNER JOIN kv_bfloat16 AS r ON l.k = r.k;

DROP TABLE IF EXISTS kv_nullable;
CREATE TABLE kv_nullable (k Nullable(Float64)) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_nullable VALUES (0.), (-0.), (NULL);
SELECT 'Nullable(Float64)', count() FROM (SELECT -0. AS k) AS l INNER JOIN kv_nullable AS r ON l.k = r.k;

DROP TABLE IF EXISTS kv_low_cardinality;
CREATE TABLE kv_low_cardinality (k LowCardinality(Float64)) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_low_cardinality VALUES (0.), (-0.);
SELECT 'LowCardinality(Float64)', count() FROM (SELECT -0. AS k) AS l INNER JOIN kv_low_cardinality AS r ON l.k = r.k;

-- A key with a floating-point type inside is not looked up.
DROP TABLE IF EXISTS kv_tuple;
CREATE TABLE kv_tuple (k Tuple(Float64, UInt8)) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_tuple VALUES ((0., 1)), ((-0., 1));
SELECT 'Tuple', count() FROM (SELECT (-0., 1)::Tuple(Float64, UInt8) AS k) AS l INNER JOIN kv_tuple AS r ON l.k = r.k SETTINGS join_algorithm = 'direct,hash';
SELECT count() FROM (SELECT (-0., 1)::Tuple(Float64, UInt8) AS k) AS l INNER JOIN kv_tuple AS r ON l.k = r.k; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS kv_array;
CREATE TABLE kv_array (k Array(Float64)) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_array VALUES ([0., 0.]), ([-0., 0.]);
SELECT 'Array', count() FROM (SELECT [-0., -0.]::Array(Float64) AS k) AS l INNER JOIN kv_array AS r ON l.k = r.k SETTINGS join_algorithm = 'direct,hash';

DROP TABLE IF EXISTS kv_map;
CREATE TABLE kv_map (k Map(String, Float64)) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_map VALUES (map('a', 0.));
SELECT 'Map', count() FROM (SELECT map('a', -0.)::Map(String, Float64) AS k) AS l INNER JOIN kv_map AS r ON l.k = r.k SETTINGS join_algorithm = 'direct,hash';

-- An `Alias` is joined as the table it points to.
DROP TABLE IF EXISTS kv_both_alias;
CREATE TABLE kv_both_alias ENGINE = Alias('kv_both');
SELECT 'Alias', toString(r.k), v FROM (SELECT -0. AS k) AS l INNER JOIN kv_both_alias AS r ON l.k = r.k ORDER BY ALL;

DROP TABLE IF EXISTS kv_tuple_alias;
CREATE TABLE kv_tuple_alias ENGINE = Alias('kv_tuple');
SELECT 'Alias, Tuple', count() FROM (SELECT (-0., 1)::Tuple(Float64, UInt8) AS k) AS l INNER JOIN kv_tuple_alias AS r ON l.k = r.k SETTINGS join_algorithm = 'direct,hash';

DROP TABLE IF EXISTS kv_keeper_map SYNC;
CREATE TABLE kv_keeper_map (k Float64, v String) ENGINE = KeeperMap('/' || currentDatabase() || '/06507_kv_keeper_map') PRIMARY KEY k;
INSERT INTO kv_keeper_map VALUES (0., 'positive'), (-0., 'negative'), (1., 'one');
SELECT 'KeeperMap', toString(l.k), toString(r.k), v FROM kv_left AS l INNER JOIN kv_keeper_map AS r ON l.k = r.k ORDER BY ALL;

DROP TABLE kv_both_alias;
DROP TABLE kv_tuple_alias;
DROP TABLE kv_left;
DROP TABLE kv_both;
DROP TABLE kv_positive;
DROP TABLE kv_float32;
DROP TABLE kv_bfloat16;
DROP TABLE kv_nullable;
DROP TABLE kv_low_cardinality;
DROP TABLE kv_tuple;
DROP TABLE kv_array;
DROP TABLE kv_map;
DROP TABLE kv_keeper_map SYNC;
