-- Tags: no-fasttest, use-rocksdb
-- `enable_case_insensitive_syntax` cannot be changed inside a `DELETE FROM` of a storage that deletes by itself.

CREATE TABLE r (k UInt32, Mixed UInt32) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO r VALUES (1, 1), (2, 5);
DELETE FROM r WHERE k IN (SELECT Mixed FROM r SETTINGS enable_case_insensitive_syntax = 1); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM r;
DELETE FROM r WHERE k IN (SELECT Mixed FROM r);
SELECT k FROM r;
DROP TABLE r;
