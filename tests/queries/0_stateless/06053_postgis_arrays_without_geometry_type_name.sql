-- `MultiPoint`, `LineString` and `Ring` are names of one type, `Array(Point)`, and `MultiLineString` and `Polygon`
-- are names of `Array(Array(Point))`. A function of arrays that does not keep the name returns a line as an array
-- that does not say what it is. The geometry functions took such an array as an area, so a line was calculated
-- as a polygon. Now an argument is a geometry only if its type says which geometry it is.

SELECT 'A line that lost the name of its type';
WITH CAST([(0, 0), (2, 0), (2, 2)] AS LineString) AS line
SELECT
    toTypeName(arrayConcat(line, [])),
    intersectsCartesian(line, 'LINESTRING(0.5 1,1.5 1)'),
    geometryType(CAST(arrayConcat(line, []) AS LineString)),
    asText(CAST(arrayConcat(line, []) AS LineString)),
    intersectsCartesian(CAST(arrayConcat(line, []) AS LineString), 'LINESTRING(0.5 1,1.5 1)'),
    intersectsCartesian(CAST(arrayConcat(line, []) AS Ring), 'LINESTRING(0.5 1,1.5 1)');

SELECT geometryType(arrayConcat(CAST([(0, 0), (2, 0), (2, 2)] AS LineString), [])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(arrayConcat(CAST([(0, 0), (2, 0), (2, 2)] AS LineString), [])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectsCartesian(arrayConcat(CAST([(0, 0), (2, 0), (2, 2)] AS LineString), []), 'LINESTRING(0.5 1,1.5 1)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT intersectsCartesian('LINESTRING(0.5 1,1.5 1)', arrayReverse(CAST([(0, 0), (2, 0), (2, 2)] AS LineString))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(lineInterpolatePointCartesian(arrayMap(p -> p, CAST([(0, 0), (2, 0), (2, 2)] AS LineString)), 0.5)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT numPoints(arrayFilter(p -> p.1 > 0, CAST([(0, 0), (2, 0), (2, 2)] AS LineString))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(convexHullCartesian(arrayPushBack(CAST([(0, 0), (2, 0), (2, 2)] AS MultiPoint), (5., 5.)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(geometryReverse(arrayDistinct(CAST([(0, 0), (2, 0), (2, 2)] AS Ring)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'Arrays and tuples without a name';
SELECT geometryType([(0., 0.), (2., 0.), (2., 2.)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType(CAST([(0, 0), (2, 0), (2, 2)] AS Array(Tuple(Float64, Float64)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType(CAST([(0, 0), (2, 0), (2, 2)] AS Array(Tuple(x Float64, y Float64)))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([[(0., 0.), (2., 0.), (2., 2.)]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([CAST((0, 0) AS Point), CAST((2, 0) AS Point)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([[CAST((0, 0) AS Point), CAST((2, 0) AS Point)]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'Only one geometry data type can be the type';
SELECT geometryType((1., 2.)), asText((1., 2.)), toTypeName(geometryTranslate((1., 2.), 1, 1));
SELECT geometryType(CAST((1, 2) AS Tuple(x Float64, y Float64))), asText(CAST((1, 2) AS Tuple(x Float64, y Float64)));
SELECT geometryType([[[(0., 0.), (2., 0.), (2., 2.)]]]), asText([[[(0., 0.), (2., 0.), (2., 2.)]]]), toTypeName(geometryTranslate([[[(0., 0.), (2., 0.), (2., 2.)]]], 1, 1));
WITH CAST([(0, 0), (2, 0), (2, 2)] AS LineString) AS a, CAST([(5, 5), (6, 6)] AS LineString) AS b
SELECT toTypeName([a, b]), geometryType([a, b]), asText([a, b]), numGeometries([a, b]), asText(lineMerge([a, b])), toTypeName(geometryReverse([a, b]));
WITH CAST([[(0, 0), (2, 0)], [(5, 5), (6, 6)]] AS MultiLineString) AS lines
SELECT toTypeName(arrayReverse(lines)), geometryType(arrayReverse(lines)), asText(arrayReverse(lines)), toTypeName(arrayFilter(x -> length(x) > 1, lines)), asText(arrayConcat(lines, []));
WITH CAST([(0, 0), (8, 0), (8, 8), (0, 8)] AS Ring) AS shell, CAST([(2, 2), (4, 2), (4, 4)] AS Ring) AS hole
SELECT toTypeName([shell, hole]), geometryType([shell, hole]), asText([shell, hole]), numInteriorRings([shell, hole]), toTypeName([[shell, hole]]), geometryType([[shell, hole]]), asText([[shell, hole]]);
WITH CAST([[(0, 0), (8, 0), (8, 8), (0, 8)]] AS Polygon) AS polygon
SELECT toTypeName(arrayReverse(polygon)), geometryType(arrayReverse(polygon)), toTypeName([polygon, polygon]), geometryType([polygon, polygon]), numGeometries([polygon, polygon]);

SELECT 'The names inside the type are not the names of a geometry data type';
SELECT geometryType([CAST([(0, 0), (2, 0)] AS MultiPoint)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([CAST([[(0, 0), (2, 0)]] AS MultiLineString)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([[CAST([(0, 0), (2, 0)] AS LineString)]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([[[[(0., 0.), (2., 0.), (2., 2.)]]]]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryType([(0, 0), (2, 0)]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'Arrays of geometries';
SELECT asText(makeLine([(1., 2.), (3., 4.)])), asText(geometryCollect([(1., 2.), (3., 4.)]));
WITH CAST([(0, 0), (2, 0), (2, 2)] AS LineString) AS a, CAST([(5, 5), (6, 6)] AS LineString) AS b
SELECT asText(geometryCollect([a, b])), asText(unionCartesian([[a, b], [b]])), asText(geometryExtent([[a, b], [b]]));
SELECT asText(geometryCollect([[(0., 0.), (2., 0.), (2., 2.)]])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(geometryCollect([[[(0., 0.), (2., 0.), (2., 2.)]]])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(unionCartesian([[[[(0., 0.), (2., 0.), (2., 2.)]]]])), asText(geometryExtent([[[[(0., 0.), (2., 0.), (2., 2.)]]]]));
SELECT asText(geometryCollect(arrayMap(line -> arrayReverse(line), [CAST([(0, 0), (2, 0), (2, 2)] AS LineString)]))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText(geometryCollect(arrayMap(line -> CAST(arrayReverse(line) AS LineString), [CAST([(0, 0), (2, 0), (2, 2)] AS LineString)])));

SELECT 'Columns';
DROP TABLE IF EXISTS postgis_unnamed_arrays;
CREATE TABLE postgis_unnamed_arrays (id UInt8, line LineString, points Array(Tuple(Float64, Float64)), rings Array(Array(Tuple(Float64, Float64)))) ENGINE = Memory;
INSERT INTO postgis_unnamed_arrays VALUES (1, [(0, 0), (2, 0), (2, 2)], [(0, 0), (2, 0), (2, 2)], [[(0, 0), (2, 0), (2, 2)]]), (2, [(0, 0), (4, 4)], [(0, 0), (4, 4), (4, 0)], [[(0, 0), (4, 4), (4, 0)], [(1, 0.5), (3, 0.5), (3, 2)]]);
SELECT id, lengthCartesian(line), asText(geometryReverse(line)) FROM postgis_unnamed_arrays ORDER BY id;
SELECT id, asText(arrayReverse(line)) FROM postgis_unnamed_arrays ORDER BY id; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, asText(CAST(arrayReverse(line) AS LineString)) FROM postgis_unnamed_arrays ORDER BY id;
SELECT id, asText(points) FROM postgis_unnamed_arrays ORDER BY id; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, asText(rings) FROM postgis_unnamed_arrays ORDER BY id; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT id, asText(CAST(points AS LineString)), asText(CAST(points AS MultiPoint)), asText(CAST(points AS Ring)), geometryIsClosed(CAST(points AS LineString)), nPoints(CAST(points AS Ring)), areaCartesian(CAST(points AS Ring)) FROM postgis_unnamed_arrays ORDER BY id;
SELECT id, asText(CAST(rings AS MultiLineString)), asText(CAST(rings AS Polygon)), lengthCartesian(CAST(rings AS MultiLineString)), areaCartesian(CAST(rings AS Polygon)), numInteriorRings(CAST(rings AS Polygon)) FROM postgis_unnamed_arrays ORDER BY id;
SELECT id, containsCartesian(CAST(points AS Ring), (3., 1.)), containsCartesian(CAST(points AS LineString), (3., 1.)), containsCartesian(CAST(points AS LineString), (1., 1.)) FROM postgis_unnamed_arrays ORDER BY id;
DROP TABLE postgis_unnamed_arrays;

SELECT 'The functions that took such an array as an area before';
SELECT areaCartesian([(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]), perimeterCartesian([(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]), areaCartesian([[(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]]), wkt([(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]);
