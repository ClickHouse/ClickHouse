-- Tags: no-fasttest, use-rocksdb
-- Tag no-fasttest, use-rocksdb: the table below is an `EmbeddedRocksDB` table, which the fast test does not build.

-- `k IN (subquery)` on the primary key of a key-value table is answered by key lookups, when the set
-- of the subquery can be moved into the type of the key. `canBeSafelyCast` (src/DataTypes/Utils.cpp)
-- says whether that is lossless, and into `String` it is for every type that has a text form.
-- A `MergeTree` table with a `String` key never asks that question for a set of another type: there
-- the primary key index is not used, and the rows come from the row-level `IN` alone
-- (see 05331_canbesafelycast_in_set_key_types). A key-value table asks it, and the answer is visible
-- in the plan: `ReadType: GetKeys` with the number of keys instead of `ReadType: FullScan`.

SET enable_json_type = 1;

DROP TABLE IF EXISTS t_kv_str;
CREATE TABLE t_kv_str (k String, v UInt8) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO t_kv_str VALUES ('42', 1), ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 2), ('1.1.1.1', 3), ('{"a":1}', 4), ('z', 5);

-- The rows: each set element is found under its text form.
SELECT 'Int32 -> String', k, v FROM t_kv_str WHERE k IN (SELECT CAST(42, 'Int32')) ORDER BY k;
SELECT 'UUID -> String', k, v FROM t_kv_str WHERE k IN (SELECT CAST('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 'UUID')) ORDER BY k;
SELECT 'IPv4 -> String', k, v FROM t_kv_str WHERE k IN (SELECT CAST('1.1.1.1', 'IPv4')) ORDER BY k;
SELECT 'JSON -> String', k, v FROM t_kv_str WHERE k IN (SELECT CAST('{"a":1}', 'JSON')) ORDER BY k;

-- The plan: one key lookup for each of them, and a full scan when the filter is not on the key.
SELECT 'Int32 -> String', extract(explain, 'ReadType: \\w+|Keys: \\d+') AS line FROM (EXPLAIN SELECT k FROM t_kv_str WHERE k IN (SELECT CAST(42, 'Int32')))
WHERE line != '';
SELECT 'UUID -> String', extract(explain, 'ReadType: \\w+|Keys: \\d+') AS line FROM (EXPLAIN SELECT k FROM t_kv_str WHERE k IN (SELECT CAST('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 'UUID')))
WHERE line != '';
SELECT 'IPv4 -> String', extract(explain, 'ReadType: \\w+|Keys: \\d+') AS line FROM (EXPLAIN SELECT k FROM t_kv_str WHERE k IN (SELECT CAST('1.1.1.1', 'IPv4')))
WHERE line != '';
SELECT 'JSON -> String', extract(explain, 'ReadType: \\w+|Keys: \\d+') AS line FROM (EXPLAIN SELECT k FROM t_kv_str WHERE k IN (SELECT CAST('{"a":1}', 'JSON')))
WHERE line != '';
SELECT 'not on the key', extract(explain, 'ReadType: \\w+|Keys: \\d+') AS line FROM (EXPLAIN SELECT k FROM t_kv_str WHERE v IN (SELECT CAST(1, 'Int32')))
WHERE line != '';

DROP TABLE t_kv_str;
