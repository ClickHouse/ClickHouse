-- A new `CREATE TABLE ... AS f(...)` without a column list, where `f` is `null`, `generateRandom` or `dictionary`,
-- is stored as a table of the engine of the function, with literal arguments.

CREATE TABLE t_null AS null('a UInt8, b String');
-- The `Null` engine supports no column `TTL`, so the stored structure has none.
CREATE TABLE t_null_ttl AS null('d DateTime TTL d + INTERVAL 1 DAY');

CREATE TABLE t_random AS generateRandom('a UInt8, s String', 2, 5, 3, SETTINGS null_ratio = 0.5);
CREATE TABLE t_random_null AS generateRandom('a UInt8', NULL, 5, 3);
CREATE TABLE t_random_plain AS generateRandom('a UInt8');
CREATE TABLE random_null_other AS generateRandom('a UInt8', NULL, 5, 3);

CREATE TABLE dict_src (id UInt64, value String) ENGINE = Memory;
INSERT INTO dict_src VALUES (1, 'one'), (2, 'two');
CREATE DICTIONARY d (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_dict AS dictionary(currentDatabase() || '.d');
CREATE TABLE t_dict_unqualified AS dictionary(d);

-- A query with a column list, and a copy `AS` such a table, keep the table function.
CREATE TABLE t_null_cols (a String) AS null();
CREATE TABLE t_null_list_ttl (d DateTime TTL d + INTERVAL 1 DAY) AS null();
CREATE TABLE t_random_cast (a String) AS generateRandom('a UInt8', 42);
CREATE TABLE t_random_same (a UInt8) AS generateRandom('a UInt8', 42);
CREATE TABLE t_random_copy AS t_random_same;
CREATE TABLE t_null_cast (a String) AS null('a UInt8');
CREATE TABLE t_dict_sub (id UInt64) AS dictionary(currentDatabase() || '.d');
-- With a column list, the dictionary is not looked up when the table is created.
CREATE TABLE t_dict_later (id UInt64, value String) AS dictionary(currentDatabase() || '.d_later');
CREATE DICTIONARY d_later (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src')) LAYOUT(FLAT()) LIFETIME(0);

SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;

-- The tables read the same as the functions.
SELECT * FROM t_dict ORDER BY id;
SELECT * FROM t_dict_unqualified ORDER BY id;
SELECT * FROM dictionary(currentDatabase() || '.d') ORDER BY id;

WITH
    (SELECT groupArray((a, s)) FROM (SELECT a, s FROM t_random LIMIT 10)) AS from_table,
    (SELECT groupArray((a, s)) FROM (SELECT a, s FROM generateRandom('a UInt8, s String', 2, 5, 3, SETTINGS null_ratio = 0.5) LIMIT 10)) AS from_function
SELECT 't_random', length(from_table), from_table = from_function
SETTINGS max_threads = 1;

WITH
    (SELECT groupArray(a) FROM (SELECT a FROM t_random_same LIMIT 10)) AS from_table,
    (SELECT groupArray(a) FROM (SELECT a FROM generateRandom('a UInt8', 42) LIMIT 10)) AS from_function
SELECT 't_random_same', length(from_table), from_table = from_function
SETTINGS max_threads = 1;

WITH
    (SELECT groupArray(a) FROM (SELECT a FROM t_random_cast LIMIT 10)) AS from_table,
    (SELECT groupArray(a) FROM (SELECT toString(a) AS a FROM generateRandom('a UInt8', 42) LIMIT 10)) AS from_function
SELECT 't_random_cast', length(from_table), from_table = from_function
SETTINGS max_threads = 1;

-- Each table with a `NULL` seed gets a random seed of its own.
WITH
    (SELECT groupArray(a) FROM (SELECT a FROM t_random_null LIMIT 100)) AS from_table,
    (SELECT groupArray(a) FROM (SELECT a FROM random_null_other LIMIT 100)) AS from_other
SELECT 't_random_null', length(from_table), from_table != from_other
SETTINGS max_threads = 1;

SELECT toTypeName(a) FROM t_random_cast LIMIT 1;

INSERT INTO t_null VALUES (1, 'x');
SELECT 't_null', count() FROM t_null;
SELECT 't_null_cast', count() FROM t_null_cast;

SELECT id FROM t_dict_sub ORDER BY id;
SELECT id FROM dictionary(currentDatabase() || '.d') ORDER BY id;
SELECT * FROM t_dict_later ORDER BY id;

DETACH TABLE t_null;
ATTACH TABLE t_null;
DETACH TABLE t_null_ttl;
ATTACH TABLE t_null_ttl;
DETACH TABLE t_random;
ATTACH TABLE t_random;
DETACH TABLE t_random_null;
ATTACH TABLE t_random_null;
DETACH TABLE t_random_plain;
ATTACH TABLE t_random_plain;
DETACH TABLE t_dict;
ATTACH TABLE t_dict;
DETACH TABLE t_dict_unqualified;
ATTACH TABLE t_dict_unqualified;
DETACH TABLE t_null_cols;
ATTACH TABLE t_null_cols;
DETACH TABLE t_null_list_ttl;
ATTACH TABLE t_null_list_ttl;
DETACH TABLE t_random_cast;
ATTACH TABLE t_random_cast;
DETACH TABLE t_random_same;
ATTACH TABLE t_random_same;
DETACH TABLE t_random_copy;
ATTACH TABLE t_random_copy;
DETACH TABLE t_null_cast;
ATTACH TABLE t_null_cast;
DETACH TABLE t_dict_sub;
ATTACH TABLE t_dict_sub;
DETACH TABLE t_dict_later;
ATTACH TABLE t_dict_later;

SELECT name, engine, replaceAll(create_table_query, currentDatabase(), 'db')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\_%' ORDER BY name;

-- `t_dict_unqualified` depends on the dictionary of the current database.
DROP TABLE t_dict;
DROP DICTIONARY d; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP TABLE t_dict_unqualified;
DROP DICTIONARY d;

-- The definition has the value of a computed argument, so the table that it was computed from can be dropped.
SET allow_nondeterministic_engine_arguments = 1;
CREATE TABLE join_src (k UInt8, s String) ENGINE = Join(ANY, LEFT, k);
INSERT INTO join_src VALUES (1, 'a UInt8');
CREATE TABLE null_computed AS null(joinGet({CLICKHOUSE_DATABASE:Identifier}.join_src, 's', toUInt8(1)));
DROP TABLE join_src;
DROP TABLE null_computed;

DROP TABLE t_null;
DROP TABLE t_null_ttl;
DROP TABLE t_random;
DROP TABLE t_random_null;
DROP TABLE t_random_plain;
DROP TABLE random_null_other;
DROP TABLE t_null_cols;
DROP TABLE t_null_list_ttl;
DROP TABLE t_random_cast;
DROP TABLE t_random_copy;
DROP TABLE t_random_same;
DROP TABLE t_null_cast;
DROP TABLE t_dict_sub;
DROP TABLE t_dict_later;
DROP DICTIONARY d_later;
DROP TABLE dict_src;
