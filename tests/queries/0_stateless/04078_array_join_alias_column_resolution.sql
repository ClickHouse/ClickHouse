-- https://github.com/ClickHouse/ClickHouse/issues/83434
-- An ALIAS column whose name starts with the name of a column (`a.k ALIAS mapKeys(a)`, `a.v ALIAS mapValues(a)`)
-- is selected by the alias of ARRAY JOIN of that column, like a column of Nested: `aa.k` for `ARRAY JOIN a AS aa`.
-- Previously the analyzer failed with "Unknown expression identifier `aa.k`".
-- Only an identifier that is not resolved in any other way is looked up like this.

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
SELECT aa.k, aa.v, toTypeName(aa.k), toTypeName(aa.v) FROM t_array_join_alias ARRAY JOIN a AS aa WHERE aa.v > 10 ORDER BY aa.k;
SELECT COLUMNS(aa.k, aa.v) FROM t_array_join_alias ARRAY JOIN a AS aa ORDER BY ALL;
SELECT arrayMap(x -> concat(aa.k, x), ['!']) FROM t_array_join_alias ARRAY JOIN a AS aa ORDER BY ALL;

-- The names of the table are the columns of the table, as before: queries use them as arrays.
SELECT 'columns of the table';
SELECT aa.k, a.k, t.a.k FROM t_array_join_alias AS t ARRAY JOIN a AS aa ORDER BY aa.k;
SELECT a.k, t.a.k, a.v FROM t_array_join_alias AS t ARRAY JOIN a ORDER BY ALL;
SELECT COLUMNS(a.k, a.v) FROM t_array_join_alias ARRAY JOIN a ORDER BY ALL;
SELECT a FROM t_array_join_alias ARRAY JOIN a PREWHERE has(a.k, 'x') ORDER BY ALL;
SELECT aa FROM t_array_join_alias ARRAY JOIN a AS aa WHERE has(a.k, 'x') AND aa.k = 'y';
SELECT a.k, a FROM t_array_join_alias ARRAY JOIN a AS a ORDER BY ALL;

DROP TABLE t_array_join_alias;

-- Only an ALIAS column that has one value for every element of the array-joined column is selected by its alias:
-- a subcolumn of that column, written as a function, as a name or as another ALIAS column.
-- `size0` is the size of the whole array.
SELECT 'not element-wise aliases';

DROP TABLE IF EXISTS t_array_join_alias_subcolumn;

CREATE TABLE t_array_join_alias_subcolumn
(
    a Array(Array(UInt8)),
    `a.n` UInt64 ALIAS getSubcolumn(a, 'size0'),
    m Map(String, UInt64),
    `m.s` Array(UInt64) ALIAS getSubcolumn(m, 'values'),
    `m.kc` Array(String) ALIAS m.keys,
    `m.s2` Array(UInt64) ALIAS m.s,
    `m.n` UInt64 ALIAS getSubcolumn(m, 'size0')
) ENGINE = Memory;

INSERT INTO t_array_join_alias_subcolumn VALUES ([[1], [2, 3, 4]], map('x', 10, 'y', 20));

SELECT mm.s, mm.kc, mm.s2, mm FROM t_array_join_alias_subcolumn ARRAY JOIN m AS mm ORDER BY mm.s;
SELECT mm.n FROM t_array_join_alias_subcolumn ARRAY JOIN m AS mm; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.n FROM t_array_join_alias_subcolumn ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT a.n, m.n, aa FROM t_array_join_alias_subcolumn ARRAY JOIN a AS aa ORDER BY aa;

DROP TABLE t_array_join_alias_subcolumn;

-- The columns are declared as in the query log table: `mapKeys` returns Array(String) here, so the ALIAS
-- expression is converted to the declared type, and the elements have the declared type.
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

DROP TABLE t_array_join_alias_log;

-- Types that are equal can differ in the name: the time zone is a part of the declared type.
DROP TABLE IF EXISTS t_array_join_alias_zone;

CREATE TABLE t_array_join_alias_zone
(
    a Map(String, DateTime('UTC')),
    `a.v` Array(DateTime('Europe/Berlin')) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_zone VALUES (map('x', toDateTime('2024-01-01 00:00:00', 'UTC')));

SELECT aa.v, toTypeName(aa.v), aa.values, toTypeName(aa.values) FROM t_array_join_alias_zone ARRAY JOIN a AS aa;

DROP TABLE t_array_join_alias_zone;

-- LEFT ARRAY JOIN adds the default value for an empty array, and it is the default value of the declared type.
-- An ALIAS column that converts the elements to another type is not selected: the conversion of the default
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

SELECT aa.k, aa.v, aa.lc, toTypeName(aa.lc) FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa ORDER BY ALL FORMAT CSV;
SELECT a.num, a.nullable FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa ORDER BY ALL FORMAT CSV;
SELECT aa.num FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.nullable FROM t_array_join_alias_empty LEFT ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_empty;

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

SELECT aa.k FROM t_array_join_alias_plain AS p INNER JOIN t_array_join_alias_right AS r ON p.id = r.id
ARRAY JOIN p.a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_left;
DROP TABLE t_array_join_alias_right;
DROP TABLE t_array_join_alias_plain;

-- The elements that are converted to the declared type are selected above another JOIN,
-- and they are NULL on the side of an outer JOIN that has no match.
SELECT 'join after array join';

DROP TABLE IF EXISTS t_array_join_alias_join;

CREATE TABLE t_array_join_alias_join
(
    id UInt64,
    a Map(LowCardinality(String), UInt64),
    `a.k` Array(String) ALIAS mapKeys(a),
    `a.v` Array(UInt64) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_join VALUES (1, map('x', 10, 'y', 20));

SELECT aa.k, aa.v, toTypeName(aa.k) FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
INNER JOIN (SELECT 1 AS id) AS r ON l.id = r.id ORDER BY ALL;

SELECT aa.v, aa.k, toTypeName(aa.v), toTypeName(aa.k) FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
RIGHT JOIN (SELECT 2::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 1;

SELECT aa.v, aa.k, toTypeName(aa.v), toTypeName(aa.k) FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
RIGHT JOIN (SELECT 2::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 0;

SELECT aa.k, aa.v FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
INNER JOIN (SELECT 'x' AS k) AS r ON aa.k = r.k;

-- A column of another table expression of the JOIN TREE with this name is that column, as before.
SELECT aa.k FROM t_array_join_alias_join AS l ARRAY JOIN a AS aa
INNER JOIN (SELECT 1 AS id, 'right' AS `aa.k`) AS r ON l.id = r.id;

DROP TABLE t_array_join_alias_join;

-- The name of the ALIAS column can be followed by a path inside of it.
SELECT 'subcolumn of the alias';

DROP TABLE IF EXISTS t_array_join_alias_nested;

CREATE TABLE t_array_join_alias_nested
(
    id UInt64,
    a Map(String, Tuple(x UInt64, arr Array(UInt64))),
    `a.v` Array(Tuple(x UInt64, arr Array(UInt64))) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_nested VALUES (1, map('p', tuple(10, [1, 2]), 'q', tuple(20, [3])));

SELECT aa.v.x, aa.v.arr, aa.v.arr.size0, toTypeName(aa.v.x) FROM t_array_join_alias_nested ARRAY JOIN a AS aa ORDER BY ALL;
SELECT aa.v.y FROM t_array_join_alias_nested ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

-- The path is one subcolumn of the array-joined column, like `aa.values.arr.size0`,
-- so it is NULL on the side of an outer JOIN that has no match as well.
SELECT aa.v.x, aa.v.arr, aa.v.arr.size0, toTypeName(aa.v.x), toTypeName(aa.v.arr), toTypeName(aa.v.arr.size0)
FROM t_array_join_alias_nested AS l ARRAY JOIN a AS aa
RIGHT JOIN (SELECT 2::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 1;

DROP TABLE t_array_join_alias_nested;

-- The same when the element of the ALIAS column is an array, which cannot be NULL itself.
DROP TABLE IF EXISTS t_array_join_alias_sizes;

CREATE TABLE t_array_join_alias_sizes
(
    id UInt64,
    a Map(String, Array(UInt64)),
    `a.v` Array(Array(UInt64)) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_sizes VALUES (1, map('x', [1, 2], 'y', [3]));

SELECT aa.v, aa.v.size0, toTypeName(aa.v.size0) FROM t_array_join_alias_sizes ARRAY JOIN a AS aa ORDER BY ALL;

SELECT aa.v, aa.v.size0, aa.values.size0, toTypeName(aa.v.size0), toTypeName(aa.values.size0)
FROM t_array_join_alias_sizes AS l ARRAY JOIN a AS aa
RIGHT JOIN (SELECT 2::UInt64 AS id) AS r ON l.id = r.id SETTINGS join_use_nulls = 1;

DROP TABLE t_array_join_alias_sizes;

-- An ALIAS of another ALIAS column is selected if no ALIAS column on the way converts the values.
SELECT 'aliases of aliases';

DROP TABLE IF EXISTS t_array_join_alias_chain;

CREATE TABLE t_array_join_alias_chain
(
    a Map(String, UInt64),
    `a.small` Array(UInt8) ALIAS mapValues(a),
    `a.v` Array(UInt64) ALIAS a.small
) ENGINE = Memory;

INSERT INTO t_array_join_alias_chain VALUES (map('x', 257));

SELECT v FROM t_array_join_alias_chain ARRAY JOIN a.v AS v;
SELECT aa.v FROM t_array_join_alias_chain ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.small FROM t_array_join_alias_chain ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_chain;

-- The array-joined column is an ALIAS column: the columns with its name are selected, not the columns
-- with the name of the column that it stands for.
DROP TABLE IF EXISTS t_array_join_alias_source;

CREATE TABLE t_array_join_alias_source
(
    a Map(String, String),
    b Map(String, String) ALIAS a,
    `a.k` Array(String) ALIAS mapValues(a),
    `b.k` Array(String) ALIAS mapKeys(b)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_source VALUES (map('key', 'value'));

SELECT bb.keys, bb.k FROM t_array_join_alias_source ARRAY JOIN b AS bb;
SELECT aa.keys, aa.k FROM t_array_join_alias_source ARRAY JOIN a AS aa;

DROP TABLE t_array_join_alias_source;

-- What the JOIN TREE does with an ordinary identifier above the ARRAY JOIN is done with this identifier as well.
SELECT 'tuple elements';

DROP TABLE IF EXISTS t_array_join_alias_tuple;

CREATE TABLE t_array_join_alias_tuple
(
    a Array(Tuple(x UInt64, y String)),
    b Array(Tuple(UInt64, String)),
    `a.by_name` Array(UInt64) ALIAS tupleElement(a, 'x'),
    `a.by_index` Array(String) ALIAS a.2,
    `a.by_subcolumn` Array(UInt64) ALIAS getSubcolumn(a, 'x'),
    `b.first` Array(UInt64) ALIAS b.1,
    `b.second` Array(String) ALIAS tupleElement(b, 2),
    `a.last` Array(String) ALIAS tupleElement(a, -1),
    `b.signed` Array(UInt64) ALIAS tupleElement(b, 1::Int64),
    `b.last` Array(String) ALIAS b.-1
) ENGINE = Memory;

INSERT INTO t_array_join_alias_tuple VALUES ([(1, 'one'), (2, 'two')], [(7, 'seven')]);

-- An element of a tuple is a subcolumn as well, by its name or by its index. The index can be signed and counted from the end.
SELECT aa.x, aa.y, aa.by_name, aa.by_index, aa.by_subcolumn, aa.last FROM t_array_join_alias_tuple ARRAY JOIN a AS aa ORDER BY ALL;
SELECT bb.1, bb.2, bb.first, bb.second, bb.signed, bb.last FROM t_array_join_alias_tuple ARRAY JOIN b AS bb;

DROP TABLE t_array_join_alias_tuple;

DROP TABLE IF EXISTS t_array_join_alias_tuple_names;

CREATE TABLE t_array_join_alias_tuple_names
(
    a Array(Tuple(x Tuple(y UInt64), `x.y` UInt64)),
    n Array(Nullable(Tuple(x UInt64, y UInt64))),
    `a.dotted` Array(UInt64) ALIAS tupleElement(a, 'x.y'),
    `a.dotted_by_index` Array(UInt64) ALIAS a.2,
    `a.nested` Array(Tuple(y UInt64)) ALIAS tupleElement(a, 'x'),
    `n.by_name` Array(Nullable(UInt64)) ALIAS tupleElement(n, 'y'),
    `n.by_index` Array(Nullable(UInt64)) ALIAS tupleElement(n, 2)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_tuple_names VALUES ([(tuple(1), 100), (tuple(2), 200)], [(1, 10), (2, 20), NULL]);

-- The subcolumn `x.y` is the element `y` of the element `x`, not the element with the name `x.y`. So an element with a dot
-- in its name is not a subcolumn, and the element `x` is not taken either: a path inside of it would be read as `x.y`.
SELECT aa.x.y, tupleElement(aa, 'x.y') FROM t_array_join_alias_tuple_names ARRAY JOIN a AS aa ORDER BY ALL;
SELECT aa.dotted FROM t_array_join_alias_tuple_names ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.dotted_by_index FROM t_array_join_alias_tuple_names ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.nested FROM t_array_join_alias_tuple_names ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

-- The tuple can be Nullable, as for tupleElement.
SELECT nn.y, nn.by_name, nn.by_index, toTypeName(nn.by_index) FROM t_array_join_alias_tuple_names ARRAY JOIN n AS nn ORDER BY ALL;

DROP TABLE t_array_join_alias_tuple_names;

SELECT 'above the array join';

DROP TABLE IF EXISTS t_array_join_alias_stages;

CREATE TABLE t_array_join_alias_stages
(
    a Array(Map(String, UInt64)),
    `a.v` Array(Array(UInt64)) ALIAS getSubcolumn(a, 'values')
) ENGINE = Memory;

INSERT INTO t_array_join_alias_stages VALUES ([map('x', 1, 'y', 2)]);

SELECT aa.values, aa.v FROM t_array_join_alias_stages ARRAY JOIN a AS aa ORDER BY ALL;
SELECT aa.values, aa.v FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa ORDER BY aa.values;

-- The ARRAY JOIN above can have an alias. The subcolumn is what its name is resolved into:
-- of the element, if the alias is the name of the column or of the subcolumn, and of the same column otherwise.
SELECT aa.values, aa.v, toTypeName(aa.v) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa AS aa ORDER BY aa.values;
SELECT aa.values, aa.v, toTypeName(aa.v) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values AS `aa.values` ORDER BY aa.values;
SELECT aa.values, aa.v, bb.values FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa AS bb ORDER BY bb.values;

-- The name of the result is the identifier as it is written, also in the list of COLUMNS when the subcolumn has become a column.
SELECT COLUMNS(aa.v) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values ORDER BY aa.v FORMAT TSVWithNames;
SELECT `aa.v` FROM (SELECT COLUMNS(aa.v) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values) ORDER BY 1;
SELECT COLUMNS(aa.v) REPLACE (99 AS `aa.v`) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values;
SELECT COLUMNS(aa.keys, aa.v) EXCEPT (`aa.v`) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values;
SELECT COLUMNS(aa.v) APPLY (toString) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values ORDER BY ALL FORMAT TSVWithNames;
SELECT COLUMNS(aa.v) APPLY (x -> x + 1) FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN aa.values ORDER BY ALL FORMAT TSVWithNames;
SELECT COLUMNS(aa.v) APPLY (toString, 'p_') FROM t_array_join_alias_stages ARRAY JOIN a AS aa FORMAT TSVWithNames;

-- The alias is of another ARRAY JOIN now, which has no such column.
SELECT aa.v FROM t_array_join_alias_stages ARRAY JOIN a AS aa ARRAY JOIN [map('z', 3)] AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_stages;

DROP TABLE IF EXISTS t_array_join_alias_stages_converted;

CREATE TABLE t_array_join_alias_stages_converted
(
    a Array(Map(String, String)),
    `a.v` Array(Array(LowCardinality(String))) ALIAS getSubcolumn(a, 'values')
) ENGINE = Memory;

INSERT INTO t_array_join_alias_stages_converted VALUES ([map('x', 'one', 'y', 'two')]);

-- The subcolumn is converted to the declared type of the alias. It is the same array above an ARRAY JOIN of another
-- subcolumn, and it is not resolved above an ARRAY JOIN that expands it: it would be the array from before that ARRAY JOIN.
SELECT aa.v, toTypeName(aa.v) FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa;
SELECT aa.keys, aa.v, toTypeName(aa.v) FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa.keys ORDER BY aa.keys;
SELECT aa.values, aa.v FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa.values ORDER BY aa.values; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.v FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.v FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.v FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa.values AS `aa.values`; -- { serverError UNKNOWN_IDENTIFIER }
SELECT aa.v, e FROM t_array_join_alias_stages_converted ARRAY JOIN a AS aa ARRAY JOIN aa.values AS e ORDER BY e;

DROP TABLE t_array_join_alias_stages_converted;

DROP TABLE IF EXISTS t_array_join_alias_using;

CREATE TABLE t_array_join_alias_using
(
    a Map(String, UInt64),
    `a.v` Array(UInt64) ALIAS mapValues(a)
) ENGINE = Memory;

INSERT INTO t_array_join_alias_using VALUES (map('left', 1));

SELECT aa.v FROM t_array_join_alias_using ARRAY JOIN a AS aa
RIGHT JOIN (SELECT ('right', 2)::Tuple(keys String, values UInt64) AS aa) AS r USING (aa); -- { serverError AMBIGUOUS_IDENTIFIER }

DROP TABLE t_array_join_alias_using;

SELECT 'subqueries';

DROP TABLE IF EXISTS t_array_join_alias_outer;
DROP TABLE IF EXISTS t_array_join_alias_inner;

CREATE TABLE t_array_join_alias_outer
(
    a Map(String, UInt64),
    `a.v` Array(UInt64) ALIAS mapValues(a)
) ENGINE = Memory;

CREATE TABLE t_array_join_alias_inner AS t_array_join_alias_outer;

INSERT INTO t_array_join_alias_outer VALUES (map('x', 100));
INSERT INTO t_array_join_alias_inner VALUES (map('y', 200));

-- The alias of ARRAY JOIN of a subquery is not the same alias of the query around it.
SELECT (SELECT groupArray(aa.v) FROM t_array_join_alias_inner ARRAY JOIN a AS aa), aa.v FROM t_array_join_alias_outer ARRAY JOIN a AS aa;
SELECT (SELECT groupArray(aa.v) FROM t_array_join_alias_inner ARRAY JOIN a AS aa), aa.v FROM t_array_join_alias_outer ARRAY JOIN a AS aa
SETTINGS allow_correlated_subqueries = 0;
SELECT aa.v FROM t_array_join_alias_outer ARRAY JOIN a AS aa WHERE aa.v + 100 IN (SELECT aa.v FROM t_array_join_alias_inner ARRAY JOIN a AS aa);
SELECT aa.v FROM t_array_join_alias_outer ARRAY JOIN a AS aa WHERE EXISTS (SELECT 1 FROM t_array_join_alias_inner ARRAY JOIN a AS aa WHERE aa.v = 200);

-- An alias of the query is resolved in the subquery that uses it.
SELECT aa.v AS x, (SELECT groupArray(x) FROM t_array_join_alias_inner ARRAY JOIN a AS aa) FROM t_array_join_alias_outer ARRAY JOIN a AS aa;

-- A lambda is a part of its query, also if it takes the identifier from an alias of the query.
SELECT arrayMap(x -> arrayMap(y -> x + y + aa.v, [10]), [1]) FROM t_array_join_alias_outer ARRAY JOIN a AS aa;
SELECT arrayMap(x -> x + v, [1]), aa.v AS v FROM t_array_join_alias_outer ARRAY JOIN a AS aa;

-- Only the query of the identifier is checked, not the queries around it: a correlated subquery uses the name of the subcolumn.
SELECT (SELECT aa.v + 1) FROM t_array_join_alias_outer ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }
SELECT (SELECT groupArray(aa.v) FROM (SELECT a FROM t_array_join_alias_inner) ARRAY JOIN a AS aa)
FROM t_array_join_alias_outer ARRAY JOIN a AS aa; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_array_join_alias_outer;
DROP TABLE t_array_join_alias_inner;

-- The identifier is looked up once at every ARRAY JOIN: with two lookups, 30 of them take 2^30 lookups.
SELECT 'consecutive array joins';
SELECT a.x
FROM (SELECT [[[[[[[[[[[[[[[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]]]]]]]]]]]]]]] AS a, 1 AS `a.x`)
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a
ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a ARRAY JOIN a;
