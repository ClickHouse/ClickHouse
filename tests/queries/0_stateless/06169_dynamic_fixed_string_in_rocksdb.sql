-- Tags: no-fasttest, use-rocksdb
-- EmbeddedRocksDB is not available in the fast test.
DROP TABLE IF EXISTS dynamic_fixed_kv;
CREATE TABLE dynamic_fixed_kv (s String, n UInt8, id UInt64)
ENGINE = EmbeddedRocksDB PRIMARY KEY (s, n);
INSERT INTO dynamic_fixed_kv VALUES ('ab', 1, 1), ('ab\0\0', 1, 2), ('ac', 1, 3), ('ab', 2, 4);

WITH CAST(toFixedString('ab', 3) AS Dynamic) AS x
SELECT id FROM dynamic_fixed_kv WHERE (s, n) IN ((x, 1)) ORDER BY id;

DROP TABLE dynamic_fixed_kv;
