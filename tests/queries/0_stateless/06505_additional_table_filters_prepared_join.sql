DROP DICTIONARY IF EXISTS dict;
DROP DICTIONARY IF EXISTS dict_cache;
DROP TABLE IF EXISTS probe;
DROP TABLE IF EXISTS source;
DROP TABLE IF EXISTS join_inner;
DROP TABLE IF EXISTS join_left;

CREATE TABLE probe (k UInt64) ENGINE = Memory;
INSERT INTO probe VALUES (1), (2), (5);

CREATE TABLE source (k UInt64, v String) ENGINE = Memory;
INSERT INTO source VALUES (1, 'a'), (2, 'b'), (3, 'c');

CREATE TABLE join_inner (k UInt64, v String, a UInt64 ALIAS k + 1) ENGINE = Join(ALL, INNER, k);
INSERT INTO join_inner SELECT * FROM source;

CREATE TABLE join_left (k UInt64, v String) ENGINE = Join(ALL, LEFT, k);
INSERT INTO join_left SELECT * FROM source;

CREATE DICTIONARY dict (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'source' DB currentDatabase())) LAYOUT(HASHED()) LIFETIME(0);

CREATE DICTIONARY dict_cache (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'source' DB currentDatabase())) LAYOUT(CACHE(SIZE_IN_CELLS 16)) LIFETIME(1000);

SELECT '-- Join table, filter by table name';
SELECT p.k, j.v FROM probe AS p ALL INNER JOIN join_inner AS j ON p.k = j.k ORDER BY p.k
SETTINGS additional_table_filters = {'join_inner': 'k != 1'};

SELECT '-- Join table, filter on an ALIAS column';
SELECT p.k, j.v FROM probe AS p ALL INNER JOIN join_inner AS j ON p.k = j.k ORDER BY p.k
SETTINGS additional_table_filters = {'join_inner': 'a != 2'};

SELECT '-- the kind of the Join table does not limit a filtered join';
SELECT p.k, j.v FROM probe AS p ALL LEFT JOIN join_inner AS j ON p.k = j.k ORDER BY p.k
SETTINGS additional_table_filters = {'join_inner': 'k != 1'};

SELECT '-- Join table, filter by alias on a column that is not selected';
SELECT p.k, j.k FROM probe AS p ALL LEFT JOIN join_left AS j ON p.k = j.k ORDER BY p.k
SETTINGS additional_table_filters = {'j': 'v != \'b\''};

SELECT '-- dictionary';
SELECT p.k, d.v FROM probe AS p ANY LEFT JOIN dict AS d ON p.k = d.k ORDER BY p.k
SETTINGS additional_table_filters = {'dict': 'k != 1'}, join_algorithm = 'direct,hash';

SELECT p.k, d.v FROM probe AS p ANY LEFT JOIN dict AS d ON p.k = d.k ORDER BY p.k
SETTINGS additional_table_filters = {'dict': 'k != 1'}, join_algorithm = 'direct'; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a dictionary that cannot be read in full is still looked up, so a filter on it is refused';
SELECT p.k, c.v FROM probe AS p ANY LEFT JOIN dict_cache AS c ON p.k = c.k ORDER BY p.k
SETTINGS additional_table_filters = {'dict_cache': 'k != 1'}, join_algorithm = 'direct,hash'; -- { serverError NOT_IMPLEMENTED }
SELECT p.k, c.v FROM probe AS p ANY LEFT JOIN dict_cache AS c ON p.k = c.k ORDER BY p.k
SETTINGS additional_table_filters = {'probe': 'k != 1'}, join_algorithm = 'direct,hash';

SELECT '-- the prepared table is used unless the filter is on it';
SELECT count() FROM (EXPLAIN SELECT p.k, j.v FROM probe AS p ALL INNER JOIN join_inner AS j ON p.k = j.k)
WHERE explain LIKE '%FilledJoin%';
SELECT count() FROM (EXPLAIN SELECT p.k, j.v FROM probe AS p ALL INNER JOIN join_inner AS j ON p.k = j.k SETTINGS additional_table_filters = {'probe': 'k != 1'})
WHERE explain LIKE '%FilledJoin%';
SELECT count() FROM (EXPLAIN SELECT p.k, j.v FROM probe AS p ALL INNER JOIN join_inner AS j ON p.k = j.k SETTINGS additional_table_filters = {'join_inner': 'k != 1'})
WHERE explain LIKE '%FilledJoin%';

DROP DICTIONARY dict_cache;
DROP DICTIONARY dict;
DROP TABLE join_left;
DROP TABLE join_inner;
DROP TABLE source;
DROP TABLE probe;
