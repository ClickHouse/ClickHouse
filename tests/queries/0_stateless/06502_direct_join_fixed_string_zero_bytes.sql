-- Tags: use-rocksdb
-- A `FixedString` equals every `String` that differs from it only in trailing zero bytes.
-- A JOIN with a key-value storage has to return all such keys, not only the one that a lookup finds.

SET join_algorithm = 'direct,hash';

DROP TABLE IF EXISTS l;
DROP DICTIONARY IF EXISTS r_dict;
DROP DICTIONARY IF EXISTS r_cache;
DROP DICTIONARY IF EXISTS r_direct;
DROP DICTIONARY IF EXISTS r_bayes;
DROP TABLE IF EXISTS r_mt;
DROP TABLE IF EXISTS r_src;
DROP TABLE IF EXISTS r_dup;
DROP TABLE IF EXISTS r_ngrams;
DROP TABLE IF EXISTS r_rdb;
DROP TABLE IF EXISTS r_rdb_lc;
DROP TABLE IF EXISTS r_rdb_tuple;

CREATE TABLE l (id UInt32, k FixedString(4)) ENGINE = Memory;
INSERT INTO l VALUES (1, 'a'), (2, 'b'), (3, ''), (4, 'zz');

CREATE TABLE r_mt (k String, v Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO r_mt VALUES ('a', 10), ('a\0', 11), ('b\0', 20), ('\0', 30), ('q\0', 40);

CREATE DICTIONARY r_dict (k String, v Int32) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'r_mt' DB currentDatabase())) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);

CREATE TABLE r_rdb (k String, v Int32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO r_rdb SELECT k, v FROM r_mt;
CREATE TABLE r_rdb_lc (k LowCardinality(String), v Int32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO r_rdb_lc SELECT k, v FROM r_mt;
CREATE TABLE r_rdb_tuple (k Tuple(String, UInt8), v Int32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO r_rdb_tuple SELECT (k, 1), v FROM r_mt;

CREATE TABLE r_src (k String, v Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO r_src VALUES ('w', 50);
CREATE DICTIONARY r_cache (k String, v Int32) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'r_src' DB currentDatabase())) LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 16)) LIFETIME(1000);

SELECT '-- the operator on the cross product';
SELECT countIf(l.k = r.k) FROM l CROSS JOIN r_mt AS r;

SELECT '-- EmbeddedRocksDB: INNER, LEFT, RIGHT, FULL, LEFT SEMI, LEFT ANTI, LEFT ANY';
SELECT hex(l.k), hex(r.k), v FROM l INNER JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l LEFT JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l RIGHT JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l FULL JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT id, hex(l.k) FROM l LEFT SEMI JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT id, hex(l.k), hex(r.k), v FROM l LEFT ANTI JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
-- ANY returns one of the matches, so only the number of matched rows is defined.
SELECT count(), countIf(v != 0) FROM l LEFT ANY JOIN r_rdb AS r ON l.k = r.k;

SELECT '-- dictionary: INNER, LEFT, RIGHT, FULL, LEFT SEMI, LEFT ANTI, LEFT ANY';
SELECT hex(l.k), hex(r.k), v FROM l INNER JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l LEFT JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l RIGHT JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT hex(l.k), hex(r.k), v FROM l FULL JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT id, hex(l.k) FROM l LEFT SEMI JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT id, hex(l.k), hex(r.k), v FROM l LEFT ANTI JOIN r_dict AS r ON l.k = r.k ORDER BY ALL;
SELECT '';
SELECT count(), countIf(v != 0) FROM l LEFT ANY JOIN r_dict AS r ON l.k = r.k;

SELECT '-- join_use_nulls';
SELECT hex(l.k), hex(r.k), v FROM l LEFT JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT '-- USING';
SELECT hex(k), hex(l.k), hex(r.k), v FROM l FULL JOIN r_rdb AS r USING (k) ORDER BY ALL;
SELECT '-- two keys';
SELECT id, v FROM l INNER JOIN r_rdb AS r ON l.k = r.k AND l.id = intDiv(r.v, 10) ORDER BY ALL;
SELECT '-- OR';
SELECT id, v FROM l INNER JOIN r_rdb AS r ON l.k = r.k OR l.id * 10 = r.v ORDER BY ALL;
SELECT '-- Nullable left key';
SELECT id, v FROM (SELECT id, toNullable(k) AS k FROM l) AS l INNER JOIN r_rdb AS r ON l.k = r.k ORDER BY ALL;
SELECT '-- LowCardinality storage key';
SELECT id, v FROM l INNER JOIN r_rdb_lc AS r ON l.k = r.k ORDER BY ALL;
SELECT '-- Tuple key';
SELECT id, v FROM (SELECT id, (k, 1::UInt8) AS k FROM l) AS l INNER JOIN r_rdb_tuple AS r ON l.k = r.k ORDER BY ALL;

SELECT '-- a cache dictionary is still looked up: read as a table it has only the cached keys';
SELECT v FROM (SELECT toFixedString('w', 4) AS k) AS l INNER JOIN r_cache AS r ON l.k = r.k;

CREATE TABLE r_dup (k String, v Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO r_dup VALUES ('w', 60), ('w', 60);
CREATE DICTIONARY r_direct (k String, v Int32) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'r_dup' DB currentDatabase())) LAYOUT(COMPLEX_KEY_DIRECT());

SELECT '-- a direct dictionary is still looked up: read as a table it repeats a key that its source repeats';
SELECT v FROM (SELECT toFixedString('w', 4) AS k) AS l INNER JOIN r_direct AS r ON l.k = r.k;

CREATE TABLE r_ngrams (ngram String, class_id UInt32, count UInt64) ENGINE = MergeTree ORDER BY ngram;
INSERT INTO r_ngrams VALUES ('good', 0, 10), ('bad', 1, 10);
CREATE DICTIONARY r_bayes (ngram String, class_id UInt32 DEFAULT 0, count UInt64 DEFAULT 0) PRIMARY KEY ngram
SOURCE(CLICKHOUSE(TABLE 'r_ngrams' DB currentDatabase())) LAYOUT(NAIVE_BAYES(class_attribute 'class_id' n 1 mode 'token')) LIFETIME(0);

SELECT '-- a naive Bayes dictionary is still looked up: it classifies any text';
SELECT class_id FROM (SELECT toFixedString('bad bad', 8) AS k) AS l INNER JOIN r_bayes AS r ON l.k = r.ngram;

SELECT '-- only the direct algorithm';
SET join_algorithm = 'direct';
SELECT id, v FROM l INNER JOIN r_rdb AS r ON l.k = r.k; -- { serverError NOT_IMPLEMENTED }
SELECT id, v FROM l INNER JOIN r_mt AS r ON l.k = r.k; -- { serverError NOT_IMPLEMENTED }
-- A `String` key on both sides is still looked up.
SELECT v FROM (SELECT toFixedString('a', 1) AS k) AS l INNER JOIN r_rdb AS r ON CAST(l.k AS String) = r.k;
SELECT v FROM (SELECT toFixedString('a', 1) AS k) AS l INNER JOIN r_mt AS r ON CAST(l.k AS String) = r.k;

DROP DICTIONARY r_dict;
DROP DICTIONARY r_cache;
DROP DICTIONARY r_direct;
DROP DICTIONARY r_bayes;
DROP TABLE l, r_mt, r_src, r_dup, r_ngrams, r_rdb, r_rdb_lc, r_rdb_tuple;
