-- A value can get into a `Geometry` column without the name of its type: from a text format, from a `String`,
-- from a literal. Then the alternatives of `Geometry` are tried one after another.
-- `GeometryCollection` is an array of the other geo types, so it accepts everything that the other arrays accept.
-- It is tried last: every input that was read as `LineString`, `MultiLineString` or `MultiPolygon`
-- before `GeometryCollection` was added is read in the same way, and only an input that no other type accepts
-- (for example, with members of different kinds) is read as a collection.

-- Part 1. Inputs that were accepted before `GeometryCollection` was added: the results are the same as they were.
-- The only exception is `(1,2)` in CSV: it was a `LineString` of one point, and now it is a `Point`, as in the other formats.

SELECT '-- TSV';
SELECT id, variantType(g), g, wkt(g) FROM format(TSV, 'id UInt32, g Geometry', $$1	(1,2)
2	[(0,0),(3,4)]
3	[(0,0)]
4	[[(0,0),(3,4),(3,0),(0,0)]]
5	[[(0,0),(1,1)],[(2,2),(3,3)]]
6	[[[(0,0),(3,4),(3,0),(0,0)]]]
7	[[[(0,0),(1,0),(1,1),(0,0)]],[[(5,5),(6,5),(6,6),(5,5)]]]
8	[]
9	[[]]
10	[[[]]]
11	[[],[(0,0)]]
12	[[[(0,0)]],[]]
13	\N
$$) ORDER BY id;

SELECT '-- CSV';
SELECT id, variantType(g), g, wkt(g) FROM format(CSV, 'id UInt32, g Geometry', $$1,"(1,2)"
2,"[(0,0),(3,4)]"
3,"[(0,0)]"
4,"[[(0,0),(3,4),(3,0),(0,0)]]"
5,"[[(0,0),(1,1)],[(2,2),(3,3)]]"
6,"[[[(0,0),(3,4),(3,0),(0,0)]]]"
7,"[[[(0,0),(1,0),(1,1),(0,0)]],[[(5,5),(6,5),(6,6),(5,5)]]]"
8,"[]"
9,"[[]]"
10,"[[[]]]"
11,"[[],[(0,0)]]"
12,"[[[(0,0)]],[]]"
13,\N
$$) ORDER BY id;

SELECT '-- Values';
SELECT id, variantType(g), g, wkt(g) FROM format(Values, 'id UInt32, g Geometry', $$
(1, (1,2)),
(2, [(0,0),(3,4)]),
(3, [(0,0)]),
(4, [[(0,0),(3,4),(3,0),(0,0)]]),
(5, [[(0,0),(1,1)],[(2,2),(3,3)]]),
(6, [[[(0,0),(3,4),(3,0),(0,0)]]]),
(7, [[[(0,0),(1,0),(1,1),(0,0)]],[[(5,5),(6,5),(6,6),(5,5)]]]),
(8, []),
(9, [[]]),
(10, [[[]]]),
(11, [[],[(0,0)]]),
(12, [[[(0,0)]],[]]),
(13, NULL)
$$) ORDER BY id;

SELECT '-- JSONEachRow';
SELECT id, variantType(g), g, wkt(g) FROM format(JSONEachRow, 'id UInt32, g Geometry', $$
{"id": 1, "g": [1,2]}
{"id": 2, "g": [[0,0],[3,4]]}
{"id": 3, "g": [[0,0]]}
{"id": 4, "g": [[[0,0],[3,4],[3,0],[0,0]]]}
{"id": 5, "g": [[[0,0],[1,1]],[[2,2],[3,3]]]}
{"id": 6, "g": [[[[0,0],[3,4],[3,0],[0,0]]]]}
{"id": 7, "g": [[[[0,0],[1,0],[1,1],[0,0]]],[[[5,5],[6,5],[6,6],[5,5]]]]}
{"id": 8, "g": []}
{"id": 9, "g": [[]]}
{"id": 10, "g": [[[]]]}
{"id": 11, "g": [[],[[0,0]]]}
{"id": 12, "g": [[[[0,0]]],[]]}
{"id": 13, "g": null}
$$) ORDER BY id;

DROP TABLE IF EXISTS geo_texts;
CREATE TABLE geo_texts (id UInt32, s String, json String) ENGINE = Memory;
INSERT INTO geo_texts VALUES
    (1, '(1,2)', '[1,2]'),
    (2, '[(0,0),(3,4)]', '[[0,0],[3,4]]'),
    (3, '[(0,0)]', '[[0,0]]'),
    (4, '[[(0,0),(3,4),(3,0),(0,0)]]', '[[[0,0],[3,4],[3,0],[0,0]]]'),
    (5, '[[(0,0),(1,1)],[(2,2),(3,3)]]', '[[[0,0],[1,1]],[[2,2],[3,3]]]'),
    (6, '[[[(0,0),(3,4),(3,0),(0,0)]]]', '[[[[0,0],[3,4],[3,0],[0,0]]]]'),
    (7, '[[[(0,0),(1,0),(1,1),(0,0)]],[[(5,5),(6,5),(6,6),(5,5)]]]', '[[[[0,0],[1,0],[1,1],[0,0]]],[[[5,5],[6,5],[6,6],[5,5]]]]'),
    (8, '[]', '[]'),
    (9, '[[]]', '[[]]'),
    (10, '[[[]]]', '[[[]]]'),
    (11, '[[],[(0,0)]]', '[[],[[0,0]]]'),
    (12, '[[[(0,0)]],[]]', '[[[[0,0]]],[]]'),
    (13, 'NULL', 'null');

SELECT '-- CAST from String';
SELECT id, variantType(CAST(s AS Geometry) AS g), g, wkt(g) FROM geo_texts ORDER BY id;
SELECT variantType('[(0,0),(3,4)]'::Geometry AS g), g, wkt(g);
SELECT variantType('[[(0,0),(3,4),(3,0),(0,0)]]'::Geometry AS g), g, wkt(g);
SELECT variantType('[]'::Geometry AS g), g, wkt(g);

SELECT '-- accurateCastOrNull from String';
SELECT id, variantType(accurateCastOrNull(s, 'Geometry') AS g), g, wkt(g) FROM geo_texts ORDER BY id;

SELECT '-- JSONExtract';
SELECT id, variantType(JSONExtract(json, 'Geometry') AS g), g, wkt(g) FROM geo_texts ORDER BY id;
SELECT variantType(JSONExtract('{"a": [[0,0],[3,4]]}', 'a', 'Geometry') AS g), g, wkt(g);

SELECT '-- query parameters';
SET param_line = '[(0,0),(3,4)]';
SET param_lines = '[[(0,0),(3,4),(3,0),(0,0)]]';
SET param_polygons = '[[[(0,0),(3,4),(3,0),(0,0)]]]';
SET param_empty = '[]';
SELECT variantType({line:Geometry} AS g), g, wkt(g);
SELECT variantType({lines:Geometry} AS g), g, wkt(g);
SELECT variantType({polygons:Geometry} AS g), g, wkt(g);
SELECT variantType({empty:Geometry} AS g), g, wkt(g);

SELECT '-- literals in INSERT ... VALUES';
DROP TABLE IF EXISTS geo_values;
CREATE TABLE geo_values (id UInt32, g Geometry) ENGINE = Memory;
INSERT INTO geo_values VALUES
    (1, (1, 2)),
    (2, [(0, 0), (3, 4)]),
    (3, [(0, 0)]),
    (4, [[(0, 0), (3, 4), (3, 0), (0, 0)]]),
    (5, [[(0, 0), (1, 1)], [(2, 2), (3, 3)]]),
    (6, [[[(0, 0), (3, 4), (3, 0), (0, 0)]]]),
    (7, [[[(0, 0), (1, 0), (1, 1), (0, 0)]], [[(5, 5), (6, 5), (6, 6), (5, 5)]]]),
    (8, []),
    (9, [[]]),
    (10, [[[]]]),
    (11, [[], [(0, 0)]]),
    (12, [[[(0, 0)]], []]),
    (13, NULL);
-- With an expression inside, a row is not read as a text: the expression is calculated and its value is converted.
INSERT INTO geo_values VALUES
    (21, (1, 1 + 1)),
    (22, [(0, 0), (1 + 2, 4)]),
    (24, [[(0, 0), (1 + 2, 4), (3, 0), (0, 0)]]),
    (26, [[[(0, 0), (1 + 2, 4), (3, 0), (0, 0)]]]);
SELECT id, variantType(g), g, wkt(g) FROM geo_values ORDER BY id;

SELECT '-- values of the geo types keep their types';
SELECT variantType(CAST((1., 2.)::Point AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([(0., 0.), (3., 4.)]::LineString AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([(0., 0.), (3., 4.)]::MultiPoint AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([(0., 0.), (3., 4.), (3., 0.), (0., 0.)]::Ring AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([[(0., 0.), (3., 4.), (3., 0.), (0., 0.)]]::Polygon AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([[(0., 0.), (3., 4.), (3., 0.), (0., 0.)]]::MultiLineString AS Geometry) AS g), wkt(g);
SELECT variantType(CAST([[[(0., 0.), (3., 4.), (3., 0.), (0., 0.)]]]::MultiPolygon AS Geometry) AS g), wkt(g);
SELECT variantType(CAST(materialize([(0., 0.), (3., 4.)]::Dynamic) AS Geometry) AS g), wkt(g);
SELECT variantType(CAST(materialize('[(0,0),(3,4)]'::Dynamic) AS Geometry) AS g), wkt(g);

SELECT '-- arrays without the name of a geo type are not converted';
SELECT CAST([(0., 0.), (3., 4.)] AS Geometry); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST(materialize([(0., 0.), (3., 4.)]) AS Geometry); -- { serverError CANNOT_CONVERT_TYPE }
SELECT CAST([[(0., 0.), (3., 4.)]] AS Geometry); -- { serverError CANNOT_CONVERT_TYPE }

SELECT '-- the functions for geometries work on the values read from a text';
SELECT lengthCartesian(g) FROM format(TSV, 'g Geometry', '[(0,0),(3,4)]');
SELECT lengthCartesian(g) FROM format(JSONEachRow, 'g Geometry', '{"g": [[0,0],[3,4]]}');
SELECT lengthCartesian(CAST('[(0,0),(3,4)]' AS Geometry));
SELECT perimeterCartesian(g), areaCartesian(g) FROM format(TSV, 'g Geometry', '[[[(0,0),(3,4),(3,0),(0,0)]]]');

-- Part 2. Inputs that no other type accepts are collections.

SELECT '-- collections: TSV';
SELECT id, variantType(g), g, wkt(g) FROM format(TSV, 'id UInt32, g Geometry', $$1	[(1,2),[(0,0),(1,1)]]
2	[[(0,0),(1,1)],(1,2)]
3	[(1,2),[[(0,0),(1,0),(1,1),(0,0)]]]
4	[(1,2),[]]
5	[[(0,0)],[[(1,1)]]]
6	[[[[(0,0),(1,0),(1,1),(0,0)]]]]
$$) ORDER BY id;

SELECT '-- collections: CSV';
SELECT id, variantType(g), g, wkt(g) FROM format(CSV, 'id UInt32, g Geometry', $$1,"[(1,2),[(0,0),(1,1)]]"
2,"[[(0,0),(1,1)],(1,2)]"
3,"[(1,2),[[(0,0),(1,0),(1,1),(0,0)]]]"
4,"[(1,2),[]]"
5,"[[(0,0)],[[(1,1)]]]"
6,"[[[[(0,0),(1,0),(1,1),(0,0)]]]]"
$$) ORDER BY id;

SELECT '-- collections: Values';
SELECT id, variantType(g), g, wkt(g) FROM format(Values, 'id UInt32, g Geometry', $$
(1, [(1,2),[(0,0),(1,1)]]),
(2, [[(0,0),(1,1)],(1,2)]),
(3, [(1,2),[[(0,0),(1,0),(1,1),(0,0)]]]),
(4, [(1,2),[]]),
(5, [[(0,0)],[[(1,1)]]]),
(6, [[[[(0,0),(1,0),(1,1),(0,0)]]]])
$$) ORDER BY id;

SELECT '-- collections: JSONEachRow';
SELECT id, variantType(g), g, wkt(g) FROM format(JSONEachRow, 'id UInt32, g Geometry', $$
{"id": 1, "g": [[1,2],[[0,0],[1,1]]]}
{"id": 2, "g": [[[0,0],[1,1]],[1,2]]}
{"id": 3, "g": [[1,2],[[[0,0],[1,0],[1,1],[0,0]]]]}
{"id": 4, "g": [[1,2],[]]}
{"id": 5, "g": [[[0,0]],[[[1,1]]]]}
{"id": 6, "g": [[[[[0,0],[1,0],[1,1],[0,0]]]]]}
$$) ORDER BY id;

DROP TABLE IF EXISTS geo_collection_texts;
CREATE TABLE geo_collection_texts (id UInt32, s String, json String) ENGINE = Memory;
INSERT INTO geo_collection_texts VALUES
    (1, '[(1,2),[(0,0),(1,1)]]', '[[1,2],[[0,0],[1,1]]]'),
    (2, '[[(0,0),(1,1)],(1,2)]', '[[[0,0],[1,1]],[1,2]]'),
    (3, '[(1,2),[[(0,0),(1,0),(1,1),(0,0)]]]', '[[1,2],[[[0,0],[1,0],[1,1],[0,0]]]]'),
    (4, '[(1,2),[]]', '[[1,2],[]]'),
    (5, '[[(0,0)],[[(1,1)]]]', '[[[0,0]],[[[1,1]]]]'),
    (6, '[[[[(0,0),(1,0),(1,1),(0,0)]]]]', '[[[[[0,0],[1,0],[1,1],[0,0]]]]]');

SELECT '-- collections: CAST from String';
SELECT id, variantType(CAST(s AS Geometry) AS g), g, wkt(g) FROM geo_collection_texts ORDER BY id;
SELECT variantType('[(1,2),[(0,0),(1,1)]]'::Geometry AS g), g, wkt(g);

-- `JSONExtract` did not reject such values before: when no alternative accepted a value as it is, its second pass replaced
-- the members that did not fit with empty arrays, so `[[1,2],[[0,0],[1,1]]]` was the `MultiLineString` `[[],[(0,0),(1,1)]]`.
-- Now the collection accepts the value as it is.
SELECT '-- collections: JSONExtract';
SELECT id, variantType(JSONExtract(json, 'Geometry') AS g), g, wkt(g) FROM geo_collection_texts ORDER BY id;

SELECT '-- collections: literals in INSERT ... VALUES';
TRUNCATE TABLE geo_values;
INSERT INTO geo_values VALUES
    (1, [(1, 2), [(0, 0), (1, 1)]]),
    (2, [[(0, 0), (1, 1)], (1, 2)]),
    (3, [(1, 2), [[(0, 0), (1, 0), (1, 1), (0, 0)]]]),
    (4, [(1, 2), []]),
    (5, [[(0, 0)], [[(1, 1)]]]),
    (6, [[[[(0, 0), (1, 0), (1, 1), (0, 0)]]]]);
SELECT id, variantType(g), g, wkt(g) FROM geo_values ORDER BY id;

-- Part 3. Collections written to a text format and read back into `Geometry`.
-- The text does not carry the types, so a collection is read back as a collection only if no other type accepts its text:
-- if the members differ in the depth of nesting (a point and a line string), or if they are multipolygons.
-- A collection of points is read back as a `LineString`, a collection of arrays of points as a `MultiLineString`,
-- a collection of arrays of arrays of points as a `MultiPolygon`, an empty one as an empty `MultiPolygon`.
-- (The same happens to the old types: a `MultiPoint` is read back as a `LineString`, a `Polygon` as a `MultiLineString`.)

DROP TABLE IF EXISTS geo_source;
CREATE TABLE geo_source (id UInt32, g Geometry) ENGINE = Memory;
INSERT INTO geo_source SELECT 1, readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))');
INSERT INTO geo_source SELECT 2, readWKT('GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)),POINT(5 5))');
INSERT INTO geo_source SELECT 3, readWKT('GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,1 0,1 1,0 0))))');
INSERT INTO geo_source SELECT 4, readWKT('GEOMETRYCOLLECTION(POINT(1 2),POINT(3 4))');
INSERT INTO geo_source SELECT 5, readWKT('GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),LINESTRING(2 2,3 3))');
INSERT INTO geo_source SELECT 6, readWKT('GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)))');
INSERT INTO geo_source SELECT 7, readWKT('GEOMETRYCOLLECTION EMPTY');
INSERT INTO geo_source SELECT 8, readWKT('MULTIPOINT((0 0),(3 4))');
INSERT INTO geo_source SELECT 9, readWKT('POLYGON((0 0,1 0,1 1,0 0))');
INSERT INTO geo_source SELECT 10, readWKT('GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),MULTIPOINT((2 2),(3 3)))');
INSERT INTO geo_source SELECT 11, readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING EMPTY)');

SELECT '-- round trip: source';
SELECT id, variantType(g), g, wkt(g) FROM geo_source ORDER BY id;

DROP TABLE IF EXISTS geo_file_tsv;
DROP TABLE IF EXISTS geo_file_csv;
DROP TABLE IF EXISTS geo_file_values;
DROP TABLE IF EXISTS geo_file_json;
CREATE TABLE geo_file_tsv (id UInt32, g Geometry) ENGINE = File(TSV);
CREATE TABLE geo_file_csv (id UInt32, g Geometry) ENGINE = File(CSV);
CREATE TABLE geo_file_values (id UInt32, g Geometry) ENGINE = File(Values);
CREATE TABLE geo_file_json (id UInt32, g Geometry) ENGINE = File(JSONEachRow);
INSERT INTO geo_file_tsv SELECT * FROM geo_source;
INSERT INTO geo_file_csv SELECT * FROM geo_source;
INSERT INTO geo_file_values SELECT * FROM geo_source;
INSERT INTO geo_file_json SELECT * FROM geo_source;

SELECT '-- round trip: TSV';
SELECT id, variantType(g), g, wkt(g) FROM geo_file_tsv ORDER BY id;
SELECT '-- round trip: CSV';
SELECT id, variantType(g), g, wkt(g) FROM geo_file_csv ORDER BY id;
SELECT '-- round trip: Values';
SELECT id, variantType(g), g, wkt(g) FROM geo_file_values ORDER BY id;
SELECT '-- round trip: JSONEachRow';
SELECT id, variantType(g), g, wkt(g) FROM geo_file_json ORDER BY id;

-- In a column of the type `GeometryCollection` itself every array is a collection.
SELECT '-- a column of the type GeometryCollection';
SELECT toTypeName(g), g, wkt(g) FROM format(TSV, 'g GeometryCollection', $$[(0,0),(3,4)]
[]
[(1,2),[(0,0),(1,1)]]
$$);

-- Part 4. A `Variant` written by hand with a collection among the alternatives. The collection is tried after
-- the alternatives that it can hold as members, and otherwise at its place by the depth of nesting:
-- before a `String`, which accepts every text.
SELECT '-- Variant(GeometryCollection, String)';
SELECT id, variantType(v), v FROM format(TSV, 'id UInt32, v Variant(GeometryCollection, String)', $$1	[(1,2),[(0,0),(1,1)]]
2	[(0,0),(3,4)]
3	[]
4	abc
$$) ORDER BY id;
SELECT '-- Variant(GeometryCollection, Point, String)';
SELECT id, variantType(v), v FROM format(TSV, 'id UInt32, v Variant(GeometryCollection, Point, String)', $$1	[(1,2),[(0,0),(1,1)]]
2	[(0,0),(3,4)]
3	(1,2)
4	abc
$$) ORDER BY id;
SELECT '-- Variant(Array(Tuple(Float64, Float64)), GeometryCollection, String)';
SELECT id, variantType(v), v FROM format(TSV, 'id UInt32, v Variant(Array(Tuple(Float64, Float64)), GeometryCollection, String)', $$1	[(1,2),[(0,0),(1,1)]]
2	[(0,0),(3,4)]
3	[]
4	abc
$$) ORDER BY id;
SELECT '-- Variant(Array(UInt64), GeometryCollection, UInt64)';
SELECT id, variantType(v), v FROM format(JSONEachRow, 'id UInt32, v Variant(Array(UInt64), GeometryCollection, UInt64)', $$
{"id": 1, "v": [[1,2],[[0,0],[1,1]]]}
{"id": 2, "v": [1,2]}
{"id": 3, "v": 5}
$$) ORDER BY id;

DROP TABLE geo_file_tsv;
DROP TABLE geo_file_csv;
DROP TABLE geo_file_values;
DROP TABLE geo_file_json;
DROP TABLE geo_source;
DROP TABLE geo_collection_texts;
DROP TABLE geo_values;
DROP TABLE geo_texts;
