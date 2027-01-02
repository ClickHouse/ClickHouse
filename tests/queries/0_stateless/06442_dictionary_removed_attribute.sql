-- Tags: shard

-- A `Distributed` table keeps the built expression of its sharding key, so `dictGet` in it is executed
-- on a dictionary that was replaced after the analysis.

-- Such a table cannot be loaded at server startup if its dictionary is missing or changed, and the stress test can leave
-- tables behind, so the `Distributed` tables are in a `Memory` database, which keeps no table metadata on disk.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;

SET distributed_foreground_insert = 1;

CREATE TABLE src (k UInt64, a UInt64, b UInt64) ENGINE = Memory;
INSERT INTO src VALUES (0, 1, 0), (1, 0, 1);

CREATE DICTIONARY d_direct (k UInt64, a UInt64, b UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(DIRECT());
CREATE DICTIONARY d_cache (k UInt64, a UInt64, b UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(CACHE(SIZE_IN_CELLS 16)) LIFETIME(1000);

CREATE TABLE data (k UInt64) ENGINE = Memory;
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dist_direct AS data ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), data,
    tupleElement(dictGet({CLICKHOUSE_DATABASE:String} || '.d_direct', ('a', 'b'), k), 'a'));
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.dist_cache AS data ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), data,
    dictGet({CLICKHOUSE_DATABASE:String} || '.d_cache', 'a', k));

INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.dist_direct SELECT number FROM numbers(2);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.dist_cache SELECT number FROM numbers(2);

CREATE OR REPLACE DICTIONARY d_direct (k UInt64, b UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(DIRECT());
CREATE OR REPLACE DICTIONARY d_cache (k UInt64, b UInt64) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(CACHE(SIZE_IN_CELLS 16)) LIFETIME(1000);

INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.dist_direct SELECT number FROM numbers(2); -- { serverError BAD_ARGUMENTS }
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.dist_cache SELECT number FROM numbers(2); -- { serverError BAD_ARGUMENTS }

CREATE OR REPLACE DICTIONARY d_cache (k UInt64, a String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src' DB currentDatabase())) LAYOUT(CACHE(SIZE_IN_CELLS 16)) LIFETIME(1000);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.dist_cache SELECT number FROM numbers(2); -- { serverError TYPE_MISMATCH }

SELECT k, count() FROM data GROUP BY k ORDER BY k;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE data;
DROP DICTIONARY d_direct;
DROP DICTIONARY d_cache;
DROP TABLE src;
