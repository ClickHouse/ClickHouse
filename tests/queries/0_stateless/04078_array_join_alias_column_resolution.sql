-- https://github.com/ClickHouse/ClickHouse/issues/83434
-- ARRAY JOIN of a Map column also array-joins the ALIAS columns whose names start with
-- the name of that column (`a.k = mapKeys(a)`, `a.v = mapValues(a)`), like the columns
-- of Nested. Previously the analyzer failed with "Unknown expression identifier `aa.k`".

DROP TABLE IF EXISTS t_array_join_alias;

CREATE TABLE t_array_join_alias
(
    a Map(String, UInt64),
    `a.k` Array(String) ALIAS mapKeys(a),
    `a.v` Array(UInt64) ALIAS mapValues(a)
) ENGINE = MergeTree() ORDER BY tuple();

INSERT INTO t_array_join_alias VALUES (map('x', 10, 'y', 20)), (map('z', 30));

SELECT 'aliased array join';
SELECT aa.k, aa.v FROM t_array_join_alias ARRAY JOIN a AS aa ORDER BY aa.k;

SELECT 'unaliased array join';
SELECT a.k, a.v FROM t_array_join_alias ARRAY JOIN a ORDER BY a.k;

-- A qualified identifier is the same column as the unqualified one.
SELECT 'qualified identifiers';
SELECT a.k AS k1, t.a.k AS k2, toTypeName(k1), toTypeName(k2) FROM t_array_join_alias AS t ARRAY JOIN a ORDER BY k1;
SELECT t_array_join_alias.a.k, t_array_join_alias.a.v FROM t_array_join_alias ARRAY JOIN a ORDER BY ALL;

-- With an alias of the array-joined column, the names of the table are the columns before ARRAY JOIN.
SELECT 'columns of the table under aliased array join';
SELECT aa.k, a.k, t.a.k FROM t_array_join_alias AS t ARRAY JOIN a AS aa ORDER BY aa.k;

-- A list of columns in COLUMNS takes the array-joined ALIAS columns, like a regular expression does.
SELECT 'list of columns';
SELECT COLUMNS(a.k, a.v) FROM t_array_join_alias ARRAY JOIN a ORDER BY ALL;
SELECT COLUMNS(aa.k, aa.v) FROM t_array_join_alias ARRAY JOIN a AS aa ORDER BY ALL;
SELECT COLUMNS('a.[kv]') FROM t_array_join_alias ARRAY JOIN a ORDER BY ALL;

DROP TABLE t_array_join_alias;

-- Only an ALIAS column that has one value for every element of the array-joined column is array-joined with it.
-- `size0` is the size of the whole array, and a column without the name prefix is not a part of the array-joined column.
SELECT 'not element-wise aliases';

DROP TABLE IF EXISTS t_array_join_alias_subcolumn;

CREATE TABLE t_array_join_alias_subcolumn
(
    a Array(Array(UInt8)),
    `a.n` UInt64 ALIAS getSubcolumn(a, 'size0'),
    c Array(UInt8),
    `c.n` UInt64 ALIAS getSubcolumn(c, 'size0'),
    m Map(String, UInt64),
    `m.s` Array(UInt64) ALIAS getSubcolumn(m, 'values'),
    `m.n` UInt64 ALIAS getSubcolumn(m, 'size0'),
    mk Array(String) ALIAS mapKeys(m)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_subcolumn VALUES ([[1], [2, 3, 4]], [5, 6, 7], map('x', 10, 'y', 20));

SELECT a.n, a FROM t_array_join_alias_subcolumn ARRAY JOIN a ORDER BY a;
SELECT c.n, c FROM t_array_join_alias_subcolumn ARRAY JOIN c ORDER BY c;
SELECT m.s, m.n, mk, m FROM t_array_join_alias_subcolumn ARRAY JOIN m ORDER BY m.s;
SELECT mm.s, mm FROM t_array_join_alias_subcolumn ARRAY JOIN m AS mm ORDER BY mm.s;
SELECT mm.n FROM t_array_join_alias_subcolumn ARRAY JOIN m AS mm; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_subcolumn;

-- The columns are declared as in the query log table: `mapKeys` returns Array(String) here, so the ALIAS
-- expression is converted to the declared type, and the elements keep the declared type.
SELECT 'declared type of the alias';

DROP TABLE IF EXISTS t_array_join_alias_log;

CREATE TABLE t_array_join_alias_log
(
    ProfileEvents Map(LowCardinality(String), UInt64),
    `ProfileEvents.Names` Array(LowCardinality(String)) ALIAS mapKeys(ProfileEvents),
    `ProfileEvents.Values` Array(UInt64) ALIAS mapValues(ProfileEvents),
    `ProfileEvents.StringNames` Array(String) ALIAS mapKeys(ProfileEvents)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_log VALUES (map('x', 10, 'y', 20)), (map('z', 30));

SELECT PE.Names, PE.Values, PE.StringNames, toTypeName(PE.Names), toTypeName(PE.Values), toTypeName(PE.StringNames)
FROM t_array_join_alias_log ARRAY JOIN ProfileEvents AS PE ORDER BY PE.Names;

SELECT ProfileEvents.Names, ProfileEvents.Values, ProfileEvents.StringNames,
    toTypeName(ProfileEvents.Names), toTypeName(ProfileEvents.Values), toTypeName(ProfileEvents.StringNames)
FROM t_array_join_alias_log ARRAY JOIN ProfileEvents ORDER BY ProfileEvents.Names;

DROP TABLE t_array_join_alias_log;

-- The ALIAS column is taken from the table of the array-joined column, not from another table of the JOIN.
SELECT 'alias of the joined table';

DROP TABLE IF EXISTS t_array_join_alias_left;
DROP TABLE IF EXISTS t_array_join_alias_right;
DROP TABLE IF EXISTS t_array_join_alias_plain;

CREATE TABLE t_array_join_alias_left (id UInt64, a Map(String, UInt64), `a.k` Array(String) ALIAS mapKeys(a)) ENGINE = Memory;
CREATE TABLE t_array_join_alias_right (id UInt64, a Map(String, UInt64), `a.k` Array(String) ALIAS mapKeys(a)) ENGINE = Memory;
CREATE TABLE t_array_join_alias_plain (id UInt64, a Map(String, UInt64)) ENGINE = Memory;

INSERT INTO t_array_join_alias_left VALUES (1, map('l1', 1));
INSERT INTO t_array_join_alias_right VALUES (1, map('r1', 1, 'r2', 2));
INSERT INTO t_array_join_alias_plain VALUES (1, map('p1', 1));

SELECT aa.k FROM t_array_join_alias_left AS l INNER JOIN t_array_join_alias_right AS r ON l.id = r.id
ARRAY JOIN r.a AS aa ORDER BY aa.k SETTINGS single_join_prefer_left_table = 0;

SELECT aa.k FROM t_array_join_alias_left AS l INNER JOIN t_array_join_alias_right AS r ON l.id = r.id
ARRAY JOIN r.a AS aa ORDER BY aa.k SETTINGS single_join_prefer_left_table = 1;

SELECT aa.k FROM t_array_join_alias_left AS l INNER JOIN t_array_join_alias_right AS r ON l.id = r.id
ARRAY JOIN l.a AS aa ORDER BY aa.k;

SELECT r.a.k, l.a.k FROM t_array_join_alias_left AS l INNER JOIN t_array_join_alias_right AS r ON l.id = r.id
ARRAY JOIN r.a ORDER BY r.a.k;

SELECT aa.k FROM t_array_join_alias_plain AS p INNER JOIN t_array_join_alias_right AS r ON p.id = r.id
ARRAY JOIN p.a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_left;
DROP TABLE t_array_join_alias_right;
DROP TABLE t_array_join_alias_plain;

-- LEFT ARRAY JOIN adds the default value for an empty array, and it is the default value of the declared type.
-- An ALIAS column that converts the elements to another type is not array-joined: the conversion of the default
-- value of the key is not the default value of the declared type, and it fails for an empty String and a number.
SELECT 'left array join of an empty map';

DROP TABLE IF EXISTS t_array_join_alias_empty;

CREATE TABLE t_array_join_alias_empty
(
    a Map(String, UInt64),
    `a.k` Array(String) ALIAS mapKeys(a),
    `a.v` Array(UInt64) ALIAS mapValues(a),
    `a.lc` Array(LowCardinality(String)) ALIAS mapKeys(a),
    `a.num` Array(UInt64) ALIAS mapKeys(a),
    `a.nullable` Array(Nullable(String)) ALIAS mapKeys(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_empty VALUES (map()), (map('1', 10));

SELECT a.k, a.v, a.lc, toTypeName(a.lc) FROM t_array_join_alias_empty LEFT ARRAY JOIN a ORDER BY ALL FORMAT CSV;
SELECT aa.k, aa.v, aa.lc, toTypeName(aa.lc) FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa ORDER BY ALL FORMAT CSV;
SELECT a.num, a.nullable FROM t_array_join_alias_empty LEFT ARRAY JOIN a ORDER BY ALL FORMAT CSV;
SELECT aa.num FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_empty;

-- The elements that are converted to the declared type are selected above another JOIN.
SELECT 'join after array join';

DROP TABLE IF EXISTS t_array_join_alias_join;

CREATE TABLE t_array_join_alias_join
(
    id UInt64,
    a Map(LowCardinality(String), UInt64),
    `a.k` Array(String) ALIAS mapKeys(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_join VALUES (1, map('x', 10, 'y', 20));

SELECT l.a.k, toTypeName(l.a.k) FROM t_array_join_alias_join AS l ARRAY JOIN a
INNER JOIN (SELECT 1 AS id) AS r ON l.id = r.id ORDER BY ALL;

SELECT aa.k, toTypeName(aa.k) FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
INNER JOIN (SELECT 1 AS id) AS r ON l.id = r.id ORDER BY ALL;

DROP TABLE t_array_join_alias_join;

-- The name of the ALIAS column can be followed by a path inside of it.
SELECT 'subcolumn of the alias';

DROP TABLE IF EXISTS t_array_join_alias_nested;

CREATE TABLE t_array_join_alias_nested
(
    a Map(String, Tuple(x UInt64)),
    `a.v` Array(Tuple(x UInt64)) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_nested VALUES (map('p', tuple(10), 'q', tuple(20)));

SELECT aa.v.x, toTypeName(aa.v.x) FROM t_array_join_alias_nested ARRAY JOIN a AS aa ORDER BY ALL;
SELECT a.v.x, t.a.v.x, toTypeName(a.v.x) FROM t_array_join_alias_nested AS t ARRAY JOIN a ORDER BY ALL;

DROP TABLE t_array_join_alias_nested;

-- The identifier is looked up once at every ARRAY JOIN: with two lookups, 30 of them take 2^30 lookups.
SELECT 'consecutive array joins';
SELECT a.x
FROM (SELECT [[[[[[[[[[[[[[[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]]]]]]]]]]]]]]] AS a, 1 AS `a.x`)
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a;
