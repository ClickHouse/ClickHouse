-- https://github.com/ClickHouse/ClickHouse/issues/146572
-- A RIGHT or FULL `Join` table keeps the rows whose key is NULL. A read returns them, `count()` counts them, and `ALTER DELETE` keeps
-- the ones it does not match.

DROP TABLE IF EXISTS all_full, all_right, any_right, semi_right, anti_right, any_right_distinct, any_full_distinct;

CREATE TABLE all_full (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, FULL, k);
CREATE TABLE all_right (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, RIGHT, k);
CREATE TABLE any_right (k Nullable(UInt64), v UInt64) ENGINE = Join(ANY, RIGHT, k);
CREATE TABLE semi_right (k Nullable(UInt64), v UInt64) ENGINE = Join(SEMI, RIGHT, k);
CREATE TABLE anti_right (k Nullable(UInt64), v UInt64) ENGINE = Join(ANTI, RIGHT, k);
CREATE TABLE any_right_distinct (k Nullable(UInt64), v UInt64) ENGINE = Join(ANY, RIGHT, k) SETTINGS any_join_distinct_right_table_keys = 1;
CREATE TABLE any_full_distinct (k Nullable(UInt64), v UInt64) ENGINE = Join(ANY, FULL, k) SETTINGS any_join_distinct_right_table_keys = 1;

-- Two INSERTs make two stored blocks.
INSERT INTO all_full VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO all_full VALUES (2, 20), (NULL, 40);
INSERT INTO all_right VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO all_right VALUES (2, 20), (NULL, 40);
INSERT INTO any_right VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO any_right VALUES (2, 20), (NULL, 40);
INSERT INTO semi_right VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO semi_right VALUES (2, 20), (NULL, 40);
INSERT INTO anti_right VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO anti_right VALUES (2, 20), (NULL, 40);
INSERT INTO any_right_distinct VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO any_right_distinct VALUES (2, 20), (NULL, 40);
INSERT INTO any_full_distinct VALUES (1, 10), (1, 11), (NULL, 30);
INSERT INTO any_full_distinct VALUES (2, 20), (NULL, 40);

SELECT '-- read';
SELECT 'all_full', groupArray((k, v)) FROM (SELECT k, v FROM all_full ORDER BY k, v);
SELECT 'all_right', groupArray((k, v)) FROM (SELECT k, v FROM all_right ORDER BY k, v);
SELECT 'any_right', groupArray((k, v)) FROM (SELECT k, v FROM any_right ORDER BY k, v);
SELECT 'semi_right', groupArray((k, v)) FROM (SELECT k, v FROM semi_right ORDER BY k, v);
SELECT 'anti_right', groupArray((k, v)) FROM (SELECT k, v FROM anti_right ORDER BY k, v);
SELECT 'any_right_distinct', groupArray((k, v)) FROM (SELECT k, v FROM any_right_distinct ORDER BY k, v);
SELECT 'any_full_distinct', groupArray((k, v)) FROM (SELECT k, v FROM any_full_distinct ORDER BY k, v);

SELECT '-- count from the table metadata';
SELECT 'all_full', count() FROM all_full SETTINGS optimize_trivial_count_query = 1;
SELECT 'all_right', count() FROM all_right SETTINGS optimize_trivial_count_query = 1;
SELECT 'any_right', count() FROM any_right SETTINGS optimize_trivial_count_query = 1;
SELECT 'semi_right', count() FROM semi_right SETTINGS optimize_trivial_count_query = 1;
SELECT 'anti_right', count() FROM anti_right SETTINGS optimize_trivial_count_query = 1;
SELECT 'any_right_distinct', count() FROM any_right_distinct SETTINGS optimize_trivial_count_query = 1;
SELECT 'any_full_distinct', count() FROM any_full_distinct SETTINGS optimize_trivial_count_query = 1;

SELECT '-- count from a read';
SELECT 'all_full', count() FROM all_full SETTINGS optimize_trivial_count_query = 0;
SELECT 'all_right', count() FROM all_right SETTINGS optimize_trivial_count_query = 0;
SELECT 'any_right', count() FROM any_right SETTINGS optimize_trivial_count_query = 0;
SELECT 'semi_right', count() FROM semi_right SETTINGS optimize_trivial_count_query = 0;
SELECT 'anti_right', count() FROM anti_right SETTINGS optimize_trivial_count_query = 0;
SELECT 'any_right_distinct', count() FROM any_right_distinct SETTINGS optimize_trivial_count_query = 0;
SELECT 'any_full_distinct', count() FROM any_full_distinct SETTINGS optimize_trivial_count_query = 0;

ALTER TABLE all_full DELETE WHERE v = 999;
ALTER TABLE all_right DELETE WHERE v = 999;
ALTER TABLE any_right DELETE WHERE v = 999;
ALTER TABLE semi_right DELETE WHERE v = 999;
ALTER TABLE anti_right DELETE WHERE v = 999;
ALTER TABLE any_right_distinct DELETE WHERE v = 999;
ALTER TABLE any_full_distinct DELETE WHERE v = 999;

SELECT '-- read after a DELETE that matches no row';
SELECT 'all_full', groupArray((k, v)) FROM (SELECT k, v FROM all_full ORDER BY k, v);
SELECT 'all_right', groupArray((k, v)) FROM (SELECT k, v FROM all_right ORDER BY k, v);
SELECT 'any_right', groupArray((k, v)) FROM (SELECT k, v FROM any_right ORDER BY k, v);
SELECT 'semi_right', groupArray((k, v)) FROM (SELECT k, v FROM semi_right ORDER BY k, v);
SELECT 'anti_right', groupArray((k, v)) FROM (SELECT k, v FROM anti_right ORDER BY k, v);
SELECT 'any_right_distinct', groupArray((k, v)) FROM (SELECT k, v FROM any_right_distinct ORDER BY k, v);
SELECT 'any_full_distinct', groupArray((k, v)) FROM (SELECT k, v FROM any_full_distinct ORDER BY k, v);

DROP TABLE all_full, all_right, any_right, semi_right, anti_right, any_right_distinct, any_full_distinct;

SELECT '-- the join sees the same rows before and after the DELETE, in memory and on disk';
CREATE TABLE all_full (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, FULL, k);
INSERT INTO all_full VALUES (1, 10), (NULL, 30);
SELECT 'before', k, v FROM (SELECT toNullable(toUInt64(2)) AS k) AS l FULL JOIN all_full USING (k) ORDER BY k, v;
ALTER TABLE all_full DELETE WHERE v = 999;
SELECT 'after', k, v FROM (SELECT toNullable(toUInt64(2)) AS k) AS l FULL JOIN all_full USING (k) ORDER BY k, v;
DETACH TABLE all_full;
ATTACH TABLE all_full;
SELECT 'attached', k, v FROM (SELECT toNullable(toUInt64(2)) AS k) AS l FULL JOIN all_full USING (k) ORDER BY k, v;
SELECT 'attached', groupArray((k, v)) FROM (SELECT k, v FROM all_full ORDER BY k, v);

SELECT '-- DELETE by the key';
ALTER TABLE all_full DELETE WHERE k = 1;
INSERT INTO all_full VALUES (3, 50), (NULL, 60);
SELECT groupArray((k, v)) FROM (SELECT k, v FROM all_full ORDER BY k, v);
ALTER TABLE all_full DELETE WHERE k IS NULL;
SELECT groupArray((k, v)) FROM (SELECT k, v FROM all_full ORDER BY k, v);
SELECT count() FROM all_full;
DROP TABLE all_full;

SELECT '-- a table with only NULL keys';
CREATE TABLE only_null (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, FULL, k);
INSERT INTO only_null VALUES (NULL, 30), (NULL, 40);
SELECT groupArray((k, v)) FROM (SELECT k, v FROM only_null ORDER BY k, v);
SELECT count() FROM only_null;
DROP TABLE only_null;

SELECT '-- NULL in one component of the key';
CREATE TABLE composite (a Nullable(UInt64), b UInt64, v UInt64) ENGINE = Join(ALL, RIGHT, a, b);
INSERT INTO composite VALUES (1, 2, 10), (NULL, 5, 30), (4, 5, 40);
SELECT groupArray((a, b, v)) FROM (SELECT a, b, v FROM composite ORDER BY a, b, v);
ALTER TABLE composite DELETE WHERE v = 999;
SELECT groupArray((a, b, v)) FROM (SELECT a, b, v FROM composite ORDER BY a, b, v);

SELECT '-- a subset of the columns';
SELECT groupArray(v) FROM (SELECT v FROM composite ORDER BY v);
SELECT groupArray(tuple(a)) FROM (SELECT a FROM composite ORDER BY a);
SELECT groupArray((v, b)) FROM (SELECT v, b FROM composite ORDER BY v);
SELECT groupArray((v, a)) FROM (SELECT v, a FROM composite ORDER BY v);
DROP TABLE composite;

SELECT '-- Nullable(String) key, blocks of one row';
CREATE TABLE string_key (k Nullable(String), v UInt64) ENGINE = Join(ALL, RIGHT, k);
INSERT INTO string_key VALUES ('a', 10), (NULL, 30);
INSERT INTO string_key VALUES ('b', 20), (NULL, 40), (NULL, 50);
SELECT groupArray((k, v)) FROM (SELECT k, v FROM string_key ORDER BY k, v) SETTINGS max_block_size = 1;
ALTER TABLE string_key DELETE WHERE v = 999;
SELECT groupArray((k, v)) FROM (SELECT k, v FROM string_key ORDER BY k, v) SETTINGS max_block_size = 1;
DROP TABLE string_key;

SELECT '-- LowCardinality(Nullable(UInt64)) key';
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE low_cardinality_key (k LowCardinality(Nullable(UInt64)), v UInt64) ENGINE = Join(ALL, FULL, k);
INSERT INTO low_cardinality_key VALUES (1, 10), (NULL, 30);
SELECT groupArray((k, v)) FROM (SELECT k, v FROM low_cardinality_key ORDER BY k, v);
ALTER TABLE low_cardinality_key DELETE WHERE v = 999;
SELECT groupArray((k, v)) FROM (SELECT k, v FROM low_cardinality_key ORDER BY k, v);
DROP TABLE low_cardinality_key;

SELECT '-- join_use_nulls';
CREATE TABLE use_nulls (k Nullable(UInt64), s String) ENGINE = Join(ALL, FULL, k) SETTINGS join_use_nulls = 1;
INSERT INTO use_nulls VALUES (1, 'a'), (NULL, 'b');
SELECT groupArray((k, s)) FROM (SELECT k, s FROM use_nulls ORDER BY k, s);
ALTER TABLE use_nulls DELETE WHERE s = 'z';
SELECT groupArray((k, s)) FROM (SELECT k, s FROM use_nulls ORDER BY k, s);
DROP TABLE use_nulls;

SELECT '-- LEFT and INNER tables do not keep a NULL key: no join can return such a row';
CREATE TABLE all_inner (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, INNER, k);
CREATE TABLE all_left (k Nullable(UInt64), v UInt64) ENGINE = Join(ALL, LEFT, k);
INSERT INTO all_inner VALUES (1, 10), (NULL, 30);
INSERT INTO all_left VALUES (1, 10), (NULL, 30);
SELECT 'all_inner', count() FROM all_inner SETTINGS optimize_trivial_count_query = 1;
SELECT 'all_inner', count() FROM all_inner SETTINGS optimize_trivial_count_query = 0;
SELECT 'all_left', count() FROM all_left SETTINGS optimize_trivial_count_query = 1;
SELECT 'all_left', count() FROM all_left SETTINGS optimize_trivial_count_query = 0;
DROP TABLE all_inner, all_left;
