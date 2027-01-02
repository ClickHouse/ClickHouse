-- Tags: use-rocksdb
-- A JOIN with an `Alias` of a dictionary or a key-value table looks the keys up, as with the table itself.

CREATE TABLE src (k UInt64, v String) ENGINE = Memory;
INSERT INTO src VALUES (1, 'd1'), (2, 'd2');

CREATE DICTIONARY dict_cache (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src')) LAYOUT(CACHE(SIZE_IN_CELLS 100)) LIFETIME(1000);
CREATE DICTIONARY dict_hashed (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src')) LAYOUT(HASHED()) LIFETIME(0);
CREATE DICTIONARY dict_range (k UInt64, s UInt64 EXPRESSION 0, e UInt64 EXPRESSION 10, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src')) LAYOUT(RANGE_HASHED()) RANGE(MIN s MAX e) LIFETIME(0);

CREATE TABLE rdb (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
INSERT INTO rdb VALUES (1, 'r1'), (2, 'r2');

CREATE TABLE cache_alias ENGINE = Alias('dict_cache');
CREATE TABLE hashed_alias ENGINE = Alias('dict_hashed');
CREATE TABLE range_alias ENGINE = Alias('dict_range');
-- An alias of an alias can only be created before the inner one.
CREATE TABLE rdb_chain ENGINE = Alias('rdb_alias');
CREATE TABLE rdb_alias ENGINE = Alias('rdb');

SELECT '-- a cache dictionary with nothing cached yet';
SELECT l.k, t.v FROM src AS l LEFT JOIN cache_alias AS t ON l.k = t.k ORDER BY ALL;

SELECT '-- direct join: table, alias, chain of aliases, dictionary, alias of the dictionary';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN rdb AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN rdb_alias AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN rdb_chain AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN dict_hashed AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN hashed_alias AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';

INSERT INTO src VALUES (3, 'd3');

SELECT '-- join_algorithm = direct';
SET join_algorithm = 'direct';
SELECT 'inner', l.k, t.v FROM src AS l INNER JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL;
SELECT 'left', l.k, t.v FROM src AS l LEFT JOIN rdb_chain AS t ON l.k = t.k ORDER BY ALL;
SELECT 'left nulls', l.k, t.v FROM src AS l LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT 'left any', l.k, t.v FROM src AS l LEFT ANY JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL;
SELECT 'left semi', l.k, t.v FROM src AS l LEFT SEMI JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL;
SELECT 'left anti', l.k FROM src AS l LEFT ANTI JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL;
SELECT 'dictionary', l.k, t.v FROM src AS l INNER JOIN hashed_alias AS t ON l.k = t.k WHERE l.k < 3 ORDER BY ALL;
SET join_algorithm = DEFAULT;

SELECT '-- additional_table_filters on the alias: no direct join';
SELECT l.k, t.v FROM src AS l LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL SETTINGS additional_table_filters = {'rdb_alias': 'k = 1'};
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l LEFT JOIN rdb_alias AS t ON l.k = t.k SETTINGS additional_table_filters = {'rdb_alias': 'k = 1'}) WHERE explain LIKE '%DirectKeyValueJoin%';

SELECT '-- range dictionary: no direct join';
SELECT l.k, t.v FROM src AS l INNER JOIN range_alias AS t ON l.k = t.k WHERE l.k < 3 ORDER BY ALL;
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT l.k, t.v FROM src AS l INNER JOIN range_alias AS t ON l.k = t.k) WHERE explain LIKE '%DirectKeyValueJoin%';

SELECT '-- CREATE VIEW does not load the dictionary';
CREATE DICTIONARY dict_no_source (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'no_such_table')) LAYOUT(HASHED()) LIFETIME(0);
CREATE TABLE no_source_alias ENGINE = Alias('dict_no_source');
CREATE VIEW view_no_source AS SELECT l.k, t.v FROM src AS l LEFT JOIN no_source_alias AS t ON l.k = t.k;
SELECT status FROM system.dictionaries WHERE database = currentDatabase() AND name = 'dict_no_source';

SELECT '-- a serialized plan reads the alias, because the lookup cannot be serialized';
CREATE TABLE dist AS src ENGINE = Distributed(test_shard_localhost, currentDatabase(), src);
SELECT k, v FROM (SELECT t.k AS k, j.v AS v FROM dist AS t LEFT JOIN rdb_alias AS j ON t.k = j.k) ORDER BY ALL
SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

DROP VIEW view_no_source;
DROP TABLE dist;
DROP TABLE no_source_alias;
DROP TABLE cache_alias;
DROP TABLE hashed_alias;
DROP TABLE range_alias;
DROP TABLE rdb_chain;
DROP TABLE rdb_alias;
DROP DICTIONARY dict_no_source;
DROP DICTIONARY dict_cache;
DROP DICTIONARY dict_hashed;
DROP DICTIONARY dict_range;
DROP TABLE rdb;
DROP TABLE src;
