-- Tags: no-fasttest
-- no-fasttest: needs EmbeddedRocksDB

-- A lookup by key must take every nonzero byte of a stored `Bool` for `true`, as reading the rows does.

DROP TABLE IF EXISTS kv;
DROP TABLE IF EXISTS kv2;

CREATE TABLE kv (b Bool, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY b;
INSERT INTO kv SELECT reinterpret(toUInt8(number), 'Bool'), number FROM numbers(4);
SELECT arraySort(groupArray(v)) FROM kv WHERE b IN (true);
SELECT arraySort(groupArray(v)) FROM kv WHERE b IN (SELECT true);
SELECT arraySort(groupArray(v)) FROM kv WHERE b IN (SELECT false);
SELECT arraySort(groupArray(v)) FROM kv WHERE materialize(b) IN (SELECT true);

CREATE TABLE kv2 (b Bool, x UInt8, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY (b, x);
INSERT INTO kv2 SELECT reinterpret(toUInt8(number), 'Bool'), 1, number FROM numbers(4);
SELECT arraySort(groupArray(v)) FROM kv2 WHERE (b, x) IN (SELECT true, 1);
SELECT arraySort(groupArray(v)) FROM kv2 WHERE (b, x) IN ((true, 1));

DROP TABLE kv;
DROP TABLE kv2;
