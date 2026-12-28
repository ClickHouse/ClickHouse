-- Tags: no-fasttest, use-rocksdb

-- A key lookup returns the same rows as a full scan for IN over a Bool or SimpleAggregateFunction(f, Bool) subquery set (#132493).

DROP TABLE IF EXISTS t_kv_u8;
DROP TABLE IF EXISTS t_kv_u16;
DROP TABLE IF EXISTS t_kv_tuple;

CREATE TABLE t_kv_u8 (k UInt8, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
CREATE TABLE t_kv_u16 (k UInt16, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
CREATE TABLE t_kv_tuple (a UInt16, b UInt8, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY (a, b);
INSERT INTO t_kv_u8 VALUES (0, 0), (1, 1), (2, 2), (3, 3);
INSERT INTO t_kv_u16 VALUES (0, 0), (1, 1), (2, 2), (3, 3);
INSERT INTO t_kv_tuple VALUES (0, 1, 0), (1, 1, 1), (2, 1, 2), (3, 1, 3);

SELECT 'saf';
SELECT arraySort(groupArray(k)) FROM t_kv_u8 WHERE k IN (SELECT anySimpleState(true));
SELECT arraySort(groupArrayIf(k, k IN (SELECT anySimpleState(true)))) FROM t_kv_u8;
SELECT arraySort(groupArray(k)) FROM t_kv_u16 WHERE k IN (SELECT anySimpleState(true));
SELECT arraySort(groupArrayIf(k, k IN (SELECT anySimpleState(true)))) FROM t_kv_u16;

SELECT 'bool';
SELECT arraySort(groupArray(k)) FROM t_kv_u8 WHERE k IN (SELECT true);
SELECT arraySort(groupArrayIf(k, k IN (SELECT true))) FROM t_kv_u8;

SELECT 'tuple';
SELECT arraySort(groupArray((a, b))) FROM t_kv_tuple WHERE (a, b) IN (SELECT true, toUInt8(1));
SELECT arraySort(groupArrayIf((a, b), (a, b) IN (SELECT true, toUInt8(1)))) FROM t_kv_tuple;

DROP TABLE t_kv_u8;
DROP TABLE t_kv_u16;
DROP TABLE t_kv_tuple;
