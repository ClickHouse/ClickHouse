-- `Nullable(Array(T))`, the experimental type of an array that can itself be NULL, distinct from an empty array:
-- what works with values in memory.

SET allow_experimental_nullable_array_type = 1;

SELECT '-- Construction';
SELECT CAST(NULL AS Nullable(Array(UInt8))) AS a, toTypeName(a), isNull(a);
SELECT CAST([1, 2] AS Nullable(Array(UInt8))) AS a, toTypeName(a), isNull(a);
SELECT []::Nullable(Array(UInt8)) AS a, isNull(a), isNotNull(a);
SELECT toNullable([1, 2]) AS a, toTypeName(a);
SELECT toNullable(materialize(['x'])) AS a, toTypeName(a);
SELECT toNullable(NULL::Nullable(Array(UInt8))) AS a, toTypeName(a);
SELECT CAST('[1,2]' AS Nullable(Array(UInt8))) AS a, toTypeName(a);
SELECT isNullable(CAST([1] AS Nullable(Array(UInt8)))), isNullable([1]);
SELECT CAST([[1], NULL, []] AS Array(Nullable(Array(UInt8)))) AS a, toTypeName(a);
SELECT CAST(([1], 2) AS Tuple(x Nullable(Array(UInt8)), y UInt8)) AS a, toTypeName(a);

SELECT '-- CAST between element types keeps NULLs';
SELECT CAST(a AS Nullable(Array(UInt16))) AS b, toTypeName(b)
FROM values('n UInt8, a Nullable(Array(UInt8))', (0, NULL), (1, [1, 2]), (2, []))
ORDER BY n;
SELECT CAST(CAST([1, 2] AS Nullable(Array(UInt8))) AS Nullable(Array(String))) AS a, toTypeName(a);
SELECT CAST(CAST(NULL AS Nullable(Array(UInt8))) AS Nullable(Array(String))) AS a, toTypeName(a);

SELECT '-- CAST to a non-Nullable array: NULL is an error, as for any Nullable type';
SELECT CAST(CAST([1] AS Nullable(Array(UInt8))) AS Array(UInt8)) AS a, toTypeName(a);
SELECT CAST(CAST(NULL AS Nullable(Array(UInt8))) AS Array(UInt8)); -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

SELECT '-- assumeNotNull, ifNull';
SELECT assumeNotNull(CAST([1] AS Nullable(Array(UInt8)))) AS a, toTypeName(a);
SELECT ifNull(CAST(NULL AS Nullable(Array(UInt8))), [42]) AS a, toTypeName(a);
SELECT ifNull(CAST([1] AS Nullable(Array(UInt8))), [42]) AS a, toTypeName(a);
-- A replacement that can be NULL too: the result is NULL only where both are.
SELECT n, ifNull(a, b) AS c, toTypeName(c)
FROM values('n UInt8, a Nullable(Array(UInt8)), b Nullable(Array(UInt8))', (1, NULL, [1]), (2, NULL, NULL), (3, [2], NULL), (4, [], [3]))
ORDER BY n;
SELECT n, ifNull(a, b) AS c, toTypeName(c)
FROM values('n UInt8, a Nullable(Array(UInt8)), b Nullable(Array(UInt16))', (1, NULL, [300]), (2, [2], NULL))
ORDER BY n;

SELECT '-- identity returns its argument as it is';
SELECT n, identity(a) AS b, toTypeName(b)
FROM values('n UInt8, a Nullable(Array(UInt8))', (1, NULL), (2, []), (3, [1]))
ORDER BY n;

DROP TABLE IF EXISTS t_nullable_array;
CREATE TABLE t_nullable_array (id UInt32, a Nullable(Array(UInt8)), b Array(Nullable(Array(String)))) ENGINE = Memory;

SELECT '-- Memory engine';
INSERT INTO t_nullable_array VALUES (1, [1, 2], [['x'], NULL]), (2, NULL, []), (3, [], [NULL]), (4, NULL, [[]]);
INSERT INTO t_nullable_array (id) VALUES (5);
INSERT INTO t_nullable_array SELECT 6, CAST([3] AS Nullable(Array(UInt8))), CAST([['y', 'z']] AS Array(Nullable(Array(String))));
SELECT id, a, isNull(a), b, toTypeName(a), toTypeName(b) FROM t_nullable_array ORDER BY id;
SELECT id FROM t_nullable_array WHERE isNull(a) ORDER BY id;
SELECT id, ifNull(a, [42]) FROM t_nullable_array ORDER BY id;
SELECT id, assumeNotNull(a) FROM t_nullable_array WHERE isNotNull(a) ORDER BY id;
SELECT count() FROM t_nullable_array;

SELECT '-- Sorting, grouping, deduplication: NULL is a value of its own, distinct from []';
SELECT a FROM t_nullable_array ORDER BY a, id;
SELECT a FROM t_nullable_array ORDER BY a DESC NULLS FIRST, id;
SELECT a, count() FROM t_nullable_array GROUP BY a ORDER BY a;
SELECT DISTINCT a FROM t_nullable_array ORDER BY a;
SELECT id, a FROM t_nullable_array ORDER BY id LIMIT 1 BY a;

SELECT '-- UNION ALL finds a nullable common type, also with a plain array';
SELECT a, toTypeName(a) FROM (SELECT [1]::Array(UInt8) AS a UNION ALL SELECT CAST(NULL AS Nullable(Array(UInt8)))) ORDER BY a;
SELECT a, toTypeName(a) FROM (SELECT a FROM t_nullable_array WHERE id = 1 UNION ALL SELECT NULL) ORDER BY a;
SELECT a, toTypeName(a) FROM (SELECT a FROM t_nullable_array WHERE id = 1 UNION ALL SELECT CAST([300] AS Nullable(Array(UInt16)))) ORDER BY a;

SELECT '-- JOIN carries the column; an unmatched row of a Nullable column is NULL';
SELECT l.id, l.a, r.id, r.a FROM t_nullable_array AS l LEFT JOIN t_nullable_array AS r ON l.id = r.id + 1 ORDER BY l.id;
SELECT l.id, r.id, r.a, toTypeName(r.a) FROM t_nullable_array AS l LEFT JOIN t_nullable_array AS r ON l.id = r.id + 1 ORDER BY l.id SETTINGS join_use_nulls = 1;

SELECT '-- Subcolumns keep the NULLs of the column';
DROP TABLE IF EXISTS t_nullable_array_subcolumns;
CREATE TABLE t_nullable_array_subcolumns
(
    n UInt8,
    a Nullable(Array(UInt8)),
    b Nullable(Array(Array(UInt8))),
    c Nullable(Array(Tuple(x UInt8, y String))),
    d Nullable(Tuple(x Array(UInt8)))
)
ENGINE = Memory;
INSERT INTO t_nullable_array_subcolumns VALUES (1, NULL, NULL, NULL, NULL), (2, [], [], [], ([])), (3, [1, 2], [[1], []], [(7, 'z')], ([3]));
SELECT n, a.null, a.size0, toTypeName(a.size0), b.size1, toTypeName(b.size1), c.x, toTypeName(c.x), c.y
FROM t_nullable_array_subcolumns ORDER BY n;
-- Below `Nullable(Tuple(...))`, an array subcolumn stays an `Array`, as before the type existed.
SELECT n, d.x, toTypeName(d.x) FROM t_nullable_array_subcolumns ORDER BY n;
DROP TABLE t_nullable_array_subcolumns;
-- Dynamic subcolumns too: a path of `JSON`, a type of `Dynamic`.
DROP TABLE IF EXISTS t_nullable_array_dynamic_subcolumns;
CREATE TABLE t_nullable_array_dynamic_subcolumns (n UInt8, a Nullable(Array(JSON)), b Nullable(Array(Dynamic))) ENGINE = Memory;
INSERT INTO t_nullable_array_dynamic_subcolumns VALUES (1, NULL, NULL), (2, [], []), (3, ['{"x" : 1}'], [42]);
SELECT n, a.x, toTypeName(a.x), b.Int64, toTypeName(b.Int64) FROM t_nullable_array_dynamic_subcolumns ORDER BY n;
DROP TABLE t_nullable_array_dynamic_subcolumns;

SELECT '-- Subqueries and views';
SELECT id, a FROM (SELECT * FROM t_nullable_array WHERE id <= 3) ORDER BY id;
DROP VIEW IF EXISTS v_nullable_array;
CREATE VIEW v_nullable_array AS SELECT id, a FROM t_nullable_array WHERE isNull(a);
SELECT * FROM v_nullable_array ORDER BY id;
DROP VIEW v_nullable_array;

SELECT '-- Output formats';
SELECT a, b FROM t_nullable_array ORDER BY id FORMAT TSV;
SELECT a, b FROM t_nullable_array ORDER BY id FORMAT CSV;
SELECT a, b FROM t_nullable_array ORDER BY id FORMAT JSONEachRow;
SELECT a, b FROM t_nullable_array ORDER BY id FORMAT JSONCompactEachRow;
SELECT a, b FROM t_nullable_array ORDER BY id FORMAT Values;
SELECT '';
SELECT a FROM t_nullable_array ORDER BY id FORMAT PrettyCompactMonoBlock;

SELECT '-- Input formats';
INSERT INTO t_nullable_array SELECT * FROM format(JSONEachRow, 'id UInt32, a Nullable(Array(UInt8)), b Array(Nullable(Array(String)))', '{"id": 10, "a": null, "b": [null, ["y"]]} {"id": 11, "a": [7], "b": []} {"id": 12, "a": [], "b": [[]]}');
INSERT INTO t_nullable_array SELECT * FROM format(TSV, 'id UInt32, a Nullable(Array(UInt8)), b Array(Nullable(Array(String)))', '13\t\\N\t[NULL]\n');
INSERT INTO t_nullable_array SELECT * FROM format(CSV, 'id UInt32, a Nullable(Array(UInt8)), b Array(Nullable(Array(String)))', '14,"[8,9]","[NULL]"\n');
SELECT id, a, b FROM t_nullable_array WHERE id >= 10 ORDER BY id;

SELECT '-- Native, through a file';
INSERT INTO FUNCTION file(currentDatabase() || '_nullable_array.native', Native) SELECT id, a, b FROM t_nullable_array ORDER BY id SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_nullable_array.native', Native, 'id UInt32, a Nullable(Array(UInt8)), b Array(Nullable(Array(String)))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_nullable_array.native', Native); -- { serverError NOT_IMPLEMENTED }

SELECT '-- Distributed queries go through the native protocol';
SELECT id, a FROM remote('127.0.0.{1,2}', currentDatabase(), t_nullable_array) WHERE id <= 2 ORDER BY id, a;

SELECT '-- Temporary tables are in memory';
CREATE TEMPORARY TABLE t_nullable_array_tmp (a Nullable(Array(UInt8)));
INSERT INTO t_nullable_array_tmp VALUES ([1]), (NULL);
SELECT a FROM t_nullable_array_tmp ORDER BY a;

SELECT '-- ALTER of a Memory table';
ALTER TABLE t_nullable_array ADD COLUMN c Nullable(Array(UInt64));
SELECT id, c FROM t_nullable_array WHERE id <= 2 ORDER BY id;

DROP TABLE t_nullable_array;
