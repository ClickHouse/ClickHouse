-- A key that reads the subcolumn `tup.f` keeps protecting `tup` when an `ALIAS` or `EPHEMERAL` column is named `tup.f`.

SET mutations_sync = 2;

SELECT 'Sorting key, ALIAS';
DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, d Date, public UInt64, tup Tuple(f UInt64), `tup.f` UInt64 ALIAS public) ENGINE = ReplacingMergeTree ORDER BY tup.f;
INSERT INTO t SELECT number, '2100-01-01', number, tuple(number) FROM numbers(10);
ALTER TABLE t UPDATE tup = tuple(9 - id) WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE t MODIFY COLUMN tup Tuple(f String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t CLEAR COLUMN tup; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t MODIFY COLUMN tup Tuple(f UInt64) TTL d + INTERVAL 1 DAY; -- { serverError ILLEGAL_COLUMN }
INSERT INTO t SELECT number, '2100-01-01', number, tuple(number) FROM numbers(10);
OPTIMIZE TABLE t FINAL;
SELECT count(), uniqExact(tup) FROM t;
DROP TABLE t;
CREATE TABLE t (d Date, public UInt64, tup Tuple(f UInt64) TTL d + INTERVAL 1 DAY, `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY tup.f; -- { serverError ILLEGAL_COLUMN }

SELECT 'Sorting key, EPHEMERAL';
CREATE TABLE t (id UInt64, tup Tuple(f UInt64), `tup.f` UInt64 EPHEMERAL) ENGINE = MergeTree ORDER BY tup.f;
ALTER TABLE t UPDATE tup = tuple(9 - id) WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t;

SELECT 'Partition key';
CREATE TABLE t (id UInt64, public UInt64, tup Tuple(f UInt64), `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY id PARTITION BY tup.f;
ALTER TABLE t UPDATE tup = tuple(9 - id) WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE t MODIFY COLUMN tup Tuple(f String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

SELECT 'Key expression';
CREATE TABLE t (id UInt64, public UInt64, tup Tuple(f UInt64), `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY intDiv(tup.f, 2);
ALTER TABLE t UPDATE tup = tuple(9 - id) WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t;

SELECT 'MATERIALIZED column behind the key';
CREATE TABLE t (id UInt64, x UInt64, public UInt64, tup Tuple(f UInt64) MATERIALIZED tuple(x), `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY tup.f;
ALTER TABLE t UPDATE x = 9 - id WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t;

SELECT 'Sign column';
CREATE TABLE t (id UInt64, public Int8, tup Tuple(sign Int8), `tup.sign` Int8 ALIAS public) ENGINE = CollapsingMergeTree(tup.sign) ORDER BY id;
ALTER TABLE t UPDATE tup = tuple(-1) WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t;
CREATE TABLE t (id UInt64, x Int8, public Int8, tup Tuple(sign Int8) MATERIALIZED tuple(x), `tup.sign` Int8 ALIAS public) ENGINE = CollapsingMergeTree(tup.sign) ORDER BY id;
ALTER TABLE t UPDATE x = -1 WHERE 1; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t;

SELECT 'Lazy change of a JSON type hint';
SET enable_json_lazy_type_hints = 1;
CREATE TABLE t (id UInt64, j JSON(a UInt64), `j.a` UInt64 ALIAS id) ENGINE = MergeTree ORDER BY j.a;
ALTER TABLE t MODIFY COLUMN j JSON(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (id UInt64, j JSON(a UInt64), `j.a` UInt64 ALIAS id) ENGINE = MergeTree ORDER BY id PARTITION BY j.a;
ALTER TABLE t MODIFY COLUMN j JSON(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

SELECT 'Lazy change of a JSON type hint that a TTL reads';
CREATE TABLE t (id UInt64, j JSON(a UInt32), `j.a` UInt32 ALIAS id) ENGINE = MergeTree ORDER BY id TTL toDateTime(j.a) + INTERVAL 1 DAY;
ALTER TABLE t MODIFY COLUMN j JSON(a Int64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (id UInt64, j JSON(a UInt32), `j.a` UInt32 EPHEMERAL) ENGINE = MergeTree ORDER BY id TTL toDateTime(j.a) + INTERVAL 1 DAY;
ALTER TABLE t MODIFY COLUMN j JSON(a Int64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (id UInt64, d Date, j JSON(a UInt32), `j.a` UInt32 ALIAS id) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY DELETE WHERE j.a > 0;
ALTER TABLE t MODIFY COLUMN j JSON(a Int64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (id UInt64, d Date, j JSON(a UInt32), `j.a` UInt32 ALIAS id) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY DELETE WHERE toTypeName(j.a) = 'Int64';
ALTER TABLE t MODIFY COLUMN j JSON(a Int64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

SELECT 'Lazy change of a JSON type hint that a projection reads';
CREATE TABLE t (id UInt64, j JSON(a UInt64), `j.a` UInt64 EPHEMERAL, PROJECTION p (SELECT id WHERE j.a > 5 ORDER BY id)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t MODIFY COLUMN j JSON(a String); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;
CREATE TABLE t (id UInt64, j JSON(a UInt64), `j.a` UInt64 EPHEMERAL, PROJECTION p (SELECT toUInt8(j.a), count() GROUP BY toUInt8(j.a))) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t MODIFY COLUMN j JSON(a Int64); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

SELECT 'The ALIAS itself: a RENAME would move the key to another subcolumn';
CREATE TABLE t (id UInt64, public UInt64, tup Tuple(f UInt64, g UInt64), `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY tup.f;
ALTER TABLE t RENAME COLUMN `tup.f` TO `tup.g`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN `tup.f`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t CLEAR COLUMN `tup.f`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP TABLE t;

SELECT 'Allowed: the key subcolumn keeps its type';
CREATE TABLE t (public UInt64, tup Tuple(f UInt64, g UInt8), `tup.f` String ALIAS toString(public)) ENGINE = MergeTree ORDER BY tup.f;
INSERT INTO t SELECT 100 + number, (number, 1) FROM numbers(3);
ALTER TABLE t MODIFY COLUMN tup Tuple(f UInt64, g UInt16);
SELECT tup, toTypeName(tup), `tup.f` FROM t ORDER BY public;
DROP TABLE t;

SELECT 'Allowed: the key does not read the subcolumn';
CREATE TABLE t (id UInt64, public UInt64, tup Tuple(f UInt64), `tup.f` UInt64 ALIAS public) ENGINE = MergeTree ORDER BY id;
INSERT INTO t SELECT number, 100 + number, tuple(number) FROM numbers(3);
ALTER TABLE t UPDATE tup = tuple(9 - id) WHERE 1;
SELECT id, tupleElement(tup, 'f'), `tup.f` FROM t ORDER BY id;
DROP TABLE t;

SELECT 'Allowed: no column has the name of the subcolumn';
CREATE TABLE t (id UInt64, tup Tuple(f UInt64)) ENGINE = MergeTree ORDER BY tup.f;
ALTER TABLE t DROP COLUMN IF EXISTS `tup.f`;
DROP TABLE t;

SELECT 'Allowed: a MATERIALIZED column reads the EPHEMERAL column, not the subcolumn';
CREATE TABLE t (id UInt64, j JSON(a UInt64), `j.a` UInt64 EPHEMERAL, m UInt64 MATERIALIZED `j.a` + 1) ENGINE = MergeTree ORDER BY id;
INSERT INTO t (id, j, `j.a`) VALUES (1, '{"a" : 5}', 100);
ALTER TABLE t MODIFY COLUMN j JSON(a String);
SELECT j, m FROM t;
DROP TABLE t;

SELECT 'Allowed: the TTL does not read the changed subcolumn, only the ALIAS does';
CREATE TABLE t (id UInt64, j JSON(a UInt32, b UInt32), `j.a` UInt32 ALIAS j.b) ENGINE = MergeTree ORDER BY id TTL toDateTime(j.a) + INTERVAL 1 DAY;
INSERT INTO t (id, j) VALUES (1, '{"a" : 4000000000, "b" : 7}');
ALTER TABLE t MODIFY COLUMN j JSON(a UInt32, b Int64);
SELECT toTypeName(j), JSONAllPathsWithTypes(j), `j.a` FROM t;
DROP TABLE t;
