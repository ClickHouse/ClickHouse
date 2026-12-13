-- Tags: no-fasttest
-- no-fasttest: the Fast test build has no Arrow, Parquet or ORC formats.

-- `MacAddress` support in the columnar formats and in `JSONExtract` / `generateRandom`.
SET allow_experimental_macaddress_type = 1;
-- The files are named per database and truncated, so that repeated and parallel runs do not collide.
SET engine_file_truncate_on_insert = 1;

DROP TABLE IF EXISTS t_macaddress_formats;
CREATE TABLE t_macaddress_formats
(
    id UInt32,
    mac MacAddress
) ENGINE = Memory;

INSERT INTO t_macaddress_formats VALUES (1, '00:1a:2b:3c:4d:5e'), (2, 'ff:ff:ff:ff:ff:ff'), (3, '00:00:00:00:00:00');

SELECT 'Arrow round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac_native.arrow', 'Arrow', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac_native.arrow', 'Arrow', 'id UInt32, mac MacAddress') ORDER BY id;

-- A `MacAddress` alternative of a `Variant` is a union child of type `uint64`, named after the type.
SELECT 'Arrow round-trip, Variant';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac_variant.arrow', 'Arrow', 'v Variant(MacAddress, String)')
SELECT CAST(mac, 'Variant(MacAddress, String)') FROM t_macaddress_formats WHERE id = 1
UNION ALL SELECT CAST('x', 'Variant(MacAddress, String)');
SELECT v, variantType(v) FROM file(currentDatabase() || '_04546_mac_variant.arrow', 'Arrow', 'v Variant(MacAddress, String)') ORDER BY toString(v);

SELECT 'Parquet round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac.parquet', 'Parquet', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac.parquet', 'Parquet', 'id UInt32, mac MacAddress') ORDER BY id;

SELECT 'ORC round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac.orc', 'ORC', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac.orc', 'ORC', 'id UInt32, mac MacAddress') ORDER BY id;

SELECT 'Avro round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac.avro', 'Avro', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac.avro', 'Avro', 'id UInt32, mac MacAddress') ORDER BY id;

SELECT 'MsgPack round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac.msgpack', 'MsgPack', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac.msgpack', 'MsgPack', 'id UInt32, mac MacAddress') ORDER BY id;

SELECT 'BSONEachRow round-trip';
INSERT INTO FUNCTION file(currentDatabase() || '_04546_mac.bson', 'BSONEachRow', 'id UInt32, mac MacAddress') SELECT id, mac FROM t_macaddress_formats ORDER BY id;
SELECT id, mac FROM file(currentDatabase() || '_04546_mac.bson', 'BSONEachRow', 'id UInt32, mac MacAddress') ORDER BY id;

SELECT 'JSONExtract';
SELECT JSONExtract('{"mac": "00:1a:2b:3c:4d:5e"}', 'mac', 'MacAddress');
SELECT JSONExtract('{"mac": "not-a-mac"}', 'mac', 'MacAddress');

SELECT 'generateRandom produces varied values that keep the 48-bit invariant';
SELECT count(), countDistinct(mac) > 1, max(CAST(mac AS UInt64)) <= 0xFFFFFFFFFFFF
FROM (SELECT mac FROM generateRandom('mac MacAddress', 42) LIMIT 1000);

DROP TABLE t_macaddress_formats;
