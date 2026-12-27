-- Tags: use-rocksdb
-- With join_use_nulls = 1 a direct LEFT JOIN returns NULL for the LowCardinality columns of rows without a match.

SET allow_suspicious_low_cardinality_types = 1;
SET join_use_nulls = 1;
SET join_algorithm = 'direct';

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS l_str;
DROP TABLE IF EXISTS r_rocksdb;
DROP TABLE IF EXISTS r_mt;
DROP TABLE IF EXISTS r_str_rocksdb;

CREATE TABLE l (id UInt64) ENGINE = Memory;
INSERT INTO l VALUES (1), (2);
CREATE TABLE l_str (k LowCardinality(String)) ENGINE = Memory;
INSERT INTO l_str VALUES ('a'), ('b');

CREATE TABLE r_rocksdb (id UInt64, s LowCardinality(String), n LowCardinality(UInt32), sn LowCardinality(Nullable(String)), p String)
ENGINE = EmbeddedRocksDB PRIMARY KEY id;
INSERT INTO r_rocksdb VALUES (1, 'one', 10, 'nullable', 'plain');
CREATE TABLE r_mt (id UInt64, s LowCardinality(String), n LowCardinality(UInt32), sn LowCardinality(Nullable(String)), p String)
ENGINE = MergeTree ORDER BY id;
INSERT INTO r_mt VALUES (1, 'one', 10, 'nullable', 'plain'), (1, 'one', 10, 'nullable', 'plain');
CREATE TABLE r_str_rocksdb (k LowCardinality(String), v UInt32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO r_str_rocksdb VALUES ('a', 1);

SELECT 'EmbeddedRocksDB';
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id;
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l ANY LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id;

SELECT 'EmbeddedRocksDB, hash';
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id SETTINGS join_algorithm = 'hash';
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l ANY LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id SETTINGS join_algorithm = 'hash';

SELECT 'MergeTree';
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l LEFT JOIN r_mt AS r ON l.id = r.id ORDER BY l.id;

SELECT 'MergeTree, hash';
SELECT l.id, r.s, isNull(r.s), r.n, isNull(r.n), r.sn, isNull(r.sn), r.p, isNull(r.p) FROM l LEFT JOIN r_mt AS r ON l.id = r.id ORDER BY l.id SETTINGS join_algorithm = 'hash';

SELECT 'no key matches';
SELECT l.id, r.s, r.n, r.sn, r.p FROM (SELECT number + 7 AS id FROM numbers(2)) AS l LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id;
SELECT l.id, r.s, r.n, r.sn, r.p FROM (SELECT number + 7 AS id FROM numbers(2)) AS l LEFT JOIN r_mt AS r ON l.id = r.id ORDER BY l.id;

SELECT 'filter';
SELECT count() FROM l LEFT JOIN r_rocksdb AS r ON l.id = r.id WHERE r.s IS NULL;
SELECT count() FROM l LEFT JOIN r_mt AS r ON l.id = r.id WHERE r.s IS NULL;

SELECT 'left anti';
SELECT l.id, r.s, r.p FROM l LEFT ANTI JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id;
SELECT l.id, r.s, r.p FROM l LEFT ANTI JOIN r_mt AS r ON l.id = r.id ORDER BY l.id;

SELECT 'right key';
SELECT l.k, r.k, isNull(r.k), r.v FROM l_str AS l LEFT JOIN r_str_rocksdb AS r ON l.k = r.k ORDER BY l.k;
SELECT l.k, r.k, isNull(r.k), r.v FROM l_str AS l LEFT JOIN r_str_rocksdb AS r ON l.k = r.k ORDER BY l.k SETTINGS join_algorithm = 'hash';

SELECT 'join_use_nulls = 0';
SELECT l.id, r.s, r.n, r.sn, r.p FROM l LEFT JOIN r_rocksdb AS r ON l.id = r.id ORDER BY l.id SETTINGS join_use_nulls = 0;
SELECT l.id, r.s, r.n, r.sn, r.p FROM l LEFT JOIN r_mt AS r ON l.id = r.id ORDER BY l.id SETTINGS join_use_nulls = 0;

DROP TABLE l, l_str, r_rocksdb, r_mt, r_str_rocksdb;
