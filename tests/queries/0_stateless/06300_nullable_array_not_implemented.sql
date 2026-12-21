-- `Nullable(Array(T))` is experimental, and the paths that do not support it yet throw `NOT_IMPLEMENTED` rather than
-- treat a NULL array as an empty one.

SET allow_experimental_nullable_array_type = 1;

SELECT '-- Engines other than Memory';
DROP TABLE IF EXISTS t_nullable_array_mt;
CREATE TABLE t_nullable_array_mt (a Nullable(Array(UInt8))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_nullable_array_mt (a Array(Nullable(Array(UInt8)))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_nullable_array_mt (a Tuple(x Nullable(Array(UInt8)))) ENGINE = Log; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_nullable_array_mt ENGINE = MergeTree ORDER BY tuple() AS SELECT CAST([1] AS Nullable(Array(UInt8))) AS a; -- { serverError NOT_IMPLEMENTED }
CREATE DICTIONARY d_nullable_array (id UInt64, a Nullable(Array(UInt8))) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0); -- { serverError NOT_IMPLEMENTED }

CREATE TABLE t_nullable_array_mt (x UInt8) ENGINE = MergeTree ORDER BY x;
ALTER TABLE t_nullable_array_mt ADD COLUMN a Nullable(Array(UInt8)); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_nullable_array_mt MODIFY COLUMN x Nullable(Array(UInt8)); -- { serverError NOT_IMPLEMENTED }
DROP TABLE t_nullable_array_mt;

DROP TABLE IF EXISTS t_nullable_array;
CREATE TABLE t_nullable_array (id UInt32, a Nullable(Array(UInt8))) ENGINE = Memory;
INSERT INTO t_nullable_array VALUES (1, [1, 2]), (2, NULL), (3, []);

SELECT '-- Functions';
SELECT length(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT empty(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT a[1] FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT a = [1, 2] FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(x -> x + 1, a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT has(a, 1) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT toString(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT if(id = 1, a, NULL) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT coalesce(a, [0]) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT tuple(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT a IN ([1, 2]) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT arrayJoin(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap(x -> isNull(x), [CAST([1] AS Nullable(Array(UInt8)))]); -- { serverError NOT_IMPLEMENTED }

SELECT '-- JOIN on the column compares it';
SELECT l.id, r.id FROM t_nullable_array AS l INNER JOIN t_nullable_array AS r ON l.a = r.a; -- { serverError NOT_IMPLEMENTED }

SELECT '-- ARRAY JOIN needs an array';
SELECT id, x FROM t_nullable_array ARRAY JOIN a AS x; -- { serverError TYPE_MISMATCH }

SELECT '-- Aggregate functions';
SELECT count(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT any(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT groupArray(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT uniqExact(a) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT id, lagInFrame(a) OVER (ORDER BY id) FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }

SELECT '-- Dynamic and JSON choose the types they store, and would store this one in any engine';
SELECT CAST(CAST([1] AS Nullable(Array(UInt8))) AS Dynamic); -- { serverError NOT_IMPLEMENTED }
SELECT CAST([CAST(NULL AS Nullable(Array(UInt8)))] AS Dynamic); -- { serverError NOT_IMPLEMENTED }
SELECT CAST(CAST(([1], 'a') AS Tuple(x Nullable(Array(UInt8)), y String)) AS JSON); -- { serverError NOT_IMPLEMENTED }
-- A type that comes with the data, here `Array(Nullable(Array(Nullable(UInt8))))` with the value [NULL, [NULL, 1]] in `RowBinary`.
SELECT * FROM format(RowBinary, 'd Dynamic', unhex('1e231e230102010002010001')); -- { serverError NOT_IMPLEMENTED }
-- The same value in the path `a` of `JSON`: a dynamic path, or the shared data.
SELECT * FROM format(RowBinary, 'j JSON', unhex('0101611e231e230102010002010001')); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM format(RowBinary, 'j JSON(max_dynamic_paths = 0)', unhex('0101611e231e230102010002010001')); -- { serverError NOT_IMPLEMENTED }
-- The type `Array(Nullable(Array(UInt8)))` in the structure of `Dynamic` in `Native`: the list of variants, the flattened list of types.
SELECT * FROM format(Native, 'd Dynamic', unhex('010101640744796e616d6963010000000000000001011d4172726179284e756c6c61626c652841727261792855496e74382929290000000000000000000100000000000000010000000000000001')); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM format(Native, 'd Dynamic', unhex('010101640744796e616d69630300000000000000011d4172726179284e756c6c61626c652841727261792855496e7438292929000100000000000000010000000000000001')); -- { serverError NOT_IMPLEMENTED }
-- `Native` input does not decode the values of the shared variant of `Dynamic`: a part decodes their types for its statistics.
DROP TABLE IF EXISTS t_nullable_array_dynamic;
CREATE TABLE t_nullable_array_dynamic (d Dynamic(max_types = 0)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_nullable_array_dynamic SELECT * FROM format(Native, 'd Dynamic(max_types = 0)', unhex('010101641444796e616d6963286d61785f74797065733d302901000000000000000000000000000000000000081e231e0101000101')); -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM t_nullable_array_dynamic;
DROP TABLE t_nullable_array_dynamic;
-- A subcolumn of `Dynamic` named by the type.
SELECT d.`Array(Nullable(Array(UInt8)))` FROM (SELECT [1]::Dynamic AS d); -- { serverError NOT_IMPLEMENTED }
SELECT j.a.:`Nullable(Array(UInt8))` FROM (SELECT '{"a" : [1]}'::JSON AS j); -- { serverError NOT_IMPLEMENTED }

SELECT '-- Functions that take a type by name';
SELECT JSONExtract('[1]', 'Nullable(Array(UInt8))'); -- { serverError NOT_IMPLEMENTED }
SELECT defaultValueOfTypeName('Nullable(Array(UInt8))'); -- { serverError NOT_IMPLEMENTED }
SELECT accurateCastOrNull([1], 'Nullable(Array(UInt8))'); -- { serverError NOT_IMPLEMENTED }
-- It makes the target type `Nullable` by itself, which rejects an array as before the type existed.
SELECT accurateCastOrDefault([1], 'Nullable(Array(UInt8))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- Formats other than Native, RowBinary and the text formats';
-- Formats that every build has; the ones from external libraries, such as Parquet, go through the same check.
-- The client creates the output format of a query.
SELECT a FROM t_nullable_array FORMAT Markdown; -- { clientError NOT_IMPLEMENTED }
SELECT a FROM t_nullable_array FORMAT XML; -- { clientError NOT_IMPLEMENTED }
SELECT a FROM t_nullable_array FORMAT TSKV; -- { clientError NOT_IMPLEMENTED }
SELECT a FROM t_nullable_array FORMAT BSONEachRow; -- { clientError NOT_IMPLEMENTED }
SELECT a FROM t_nullable_array FORMAT SQLInsert; -- { clientError NOT_IMPLEMENTED }
-- The server creates the format of a file.
INSERT INTO FUNCTION file(currentDatabase() || '_nullable_array.bson', BSONEachRow) SELECT a FROM t_nullable_array; -- { serverError NOT_IMPLEMENTED }
SELECT * FROM format(BSONEachRow, 'a Nullable(Array(UInt8))', ''); -- { serverError NOT_IMPLEMENTED }

SELECT '-- Query parameters';
SET param_x = '[1]';
SELECT {x:Nullable(Array(UInt8))}; -- { serverError NOT_IMPLEMENTED }

SELECT '-- Schema inference';
SELECT * FROM format(TSVWithNamesAndTypes, 'a\nNullable(Array(UInt8))\n[1]\n'); -- { serverError NOT_IMPLEMENTED }
SELECT * FROM format(JSONCompactEachRowWithNamesAndTypes, '["a"]\n["Nullable(Array(UInt8))"]\n[[1]]\n'); -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_nullable_array;
