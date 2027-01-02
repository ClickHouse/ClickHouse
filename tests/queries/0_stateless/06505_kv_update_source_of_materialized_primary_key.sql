-- Tags: no-ordinary-database, no-fasttest, use-rocksdb
-- Tag no-ordinary-database: KeeperMap doesn't support Ordinary database
-- Tag no-fasttest: In fasttest, ENABLE_LIBRARIES=0, so rocksdb engine is not enabled by default

-- An UPDATE that recomputes a MATERIALIZED primary key is refused: the row would be written under the new key,
-- over the row that is stored there.

DROP TABLE IF EXISTS kv_rocksdb;
CREATE TABLE kv_rocksdb (x UInt32, k UInt32 MATERIALIZED x * 10, v String, m String MATERIALIZED upper(v))
ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_rocksdb VALUES (1, 'a'), (2, 'b');

ALTER TABLE kv_rocksdb UPDATE x = 99 WHERE x = 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE kv_rocksdb UPDATE x = 2 WHERE x = 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE kv_rocksdb UPDATE v = 'c' WHERE x = 1;
SELECT 'EmbeddedRocksDB', x, k, v, m FROM kv_rocksdb ORDER BY k;

DROP TABLE kv_rocksdb;

-- The key depends on the updated column through another MATERIALIZED column, and it is a part of a composite key.
DROP TABLE IF EXISTS kv_rocksdb_chain;
CREATE TABLE kv_rocksdb_chain (id UInt32, x UInt32, h UInt32 MATERIALIZED x + 1, k UInt32 MATERIALIZED h * 10, v String)
ENGINE = EmbeddedRocksDB PRIMARY KEY (id, k);
INSERT INTO kv_rocksdb_chain VALUES (1, 1, 'a'), (1, 2, 'b');

ALTER TABLE kv_rocksdb_chain UPDATE x = 2 WHERE x = 1; -- { serverError CANNOT_UPDATE_COLUMN }
SELECT 'chain', id, x, h, k, v FROM kv_rocksdb_chain ORDER BY id, k;

DROP TABLE kv_rocksdb_chain;

-- An UPDATE does not recompute a DEFAULT key.
DROP TABLE IF EXISTS kv_rocksdb_default;
CREATE TABLE kv_rocksdb_default (x UInt32, k UInt32 DEFAULT x * 10, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO kv_rocksdb_default (x, v) VALUES (1, 'a'), (2, 'b');

ALTER TABLE kv_rocksdb_default UPDATE x = 2 WHERE x = 1;
SELECT 'DEFAULT', x, k, v FROM kv_rocksdb_default ORDER BY k;

DROP TABLE kv_rocksdb_default;

DROP TABLE IF EXISTS kv_keeper_map;
CREATE TABLE kv_keeper_map (x UInt32, k UInt32 MATERIALIZED x * 10, v String, m String MATERIALIZED upper(v))
ENGINE = KeeperMap('/' || currentDatabase() || '/kv_keeper_map') PRIMARY KEY k;
INSERT INTO kv_keeper_map VALUES (1, 'a'), (2, 'b');

ALTER TABLE kv_keeper_map UPDATE x = 99 WHERE x = 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE kv_keeper_map UPDATE x = 2 WHERE x = 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE kv_keeper_map UPDATE x = 2 WHERE x = 1 SETTINGS keeper_map_strict_mode = 1; -- { serverError CANNOT_UPDATE_COLUMN }
ALTER TABLE kv_keeper_map UPDATE v = 'c' WHERE x = 1;
SELECT 'KeeperMap', x, k, v, m FROM kv_keeper_map ORDER BY k;

DROP TABLE kv_keeper_map;
