-- `geometryExtent` (`ST_Extent`): the bounding box of the geometries of an array as a geometry.
-- The expected results are the ones of PostGIS 3.7 for `ST_AsText(ST_Extent(geometry)::geometry)` over the same geometries.

SELECT '-- A polygon, a line and a point';
SELECT asText(geometryExtent(['POINT(0.1 0.2)', 'LINESTRING(0.3 0.7,-1 5)']));
SELECT asText(ST_Extent(['POLYGON((1 1,4 1,4 3,1 1))', 'POINT(7 -2)', 'MULTILINESTRING((0 0,1 1),(5 5,6 9))']));
SELECT asText(st_extent(['MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((10 10,11 10,11 12,10 10)))', 'MULTIPOINT((3 20),(-4 1))']));

SELECT '-- A box without a width or a height is a line, and a box that is a point is a point';
SELECT asText(geometryExtent(['POINT(1 2)', 'POINT(1 5)']));
SELECT asText(geometryExtent(['POINT(1 2)', 'POINT(7 2)']));
SELECT asText(geometryExtent(['POINT(1 2)', 'POINT(1 2)']));
SELECT asText(geometryExtent(['POINT(1 2)']));
SELECT asText(geometryExtent(['LINESTRING(3 0,3 9)']));

SELECT '-- The geometries without points and the NULL elements are skipped';
SELECT asText(geometryExtent(['POINT(0.1 0.2)', 'LINESTRING(0.3 0.7,-1 5)', NULL, 'POLYGON EMPTY']));
SELECT asText(geometryExtent(['POINT EMPTY', 'POINT(5 6)', 'MULTIPOLYGON EMPTY', 'POINT(3 8)']));

SELECT '-- NULL if no geometry has a point';
SELECT geometryExtent(['POINT EMPTY', NULL]) IS NULL, geometryExtent(['LINESTRING EMPTY']) IS NULL;
SELECT geometryExtent(CAST([] AS Array(String))) IS NULL, geometryExtent(CAST([NULL] AS Array(Nullable(String)))) IS NULL;

SELECT '-- Large and small coordinates are kept as they are';
SELECT asText(geometryExtent(['POINT(0.1 0.2)', 'POINT(1e-300 1e300)', 'POINT(0.30000000000000004 0.1)']));
SELECT asText(geometryExtent(['POINT(-1.7976931348623157e308 0)', 'POINT(1.7976931348623157e308 1)']));

SELECT '-- Arrays of geometry data types and of Geometry';
SELECT asText(geometryExtent([(1., 2.), (5., -3.)])), toTypeName(geometryExtent([(1., 2.), (5., -3.)]));
SELECT asText(geometryExtent([[(0., 0.), (2., 5.)], [(-1., 1.), (0., 0.)]]::Array(LineString)));
SELECT asText(geometryExtent([[[(0., 0.), (4., 0.), (4., 4.), (0., 0.)]]]::Array(Polygon)));
SELECT asText(geometryExtent([geometryFromText('POINT(1 1)'), geometryFromText('LINESTRING(0 5,9 7)'), geometryFromText('POLYGON EMPTY')]));
SELECT asText(geometryExtent([(nan, 1.), (2., 3.)]));

SELECT '-- As an aggregate function of PostGIS: over groupArray';
SELECT asText(geometryExtent(groupArray(p))) FROM (SELECT makePoint(number, number * 2) AS p FROM numbers(4));
SELECT k, asText(ST_Extent(groupArray(g))) FROM (SELECT number % 3 AS k, makeLine(makePoint(number, 0), makePoint(0, number)) AS g FROM numbers(1, 9)) GROUP BY k ORDER BY k;
SELECT k, asText(ST_Extent(groupArray(g))) AS box FROM (SELECT number % 2 AS k, if(number < 2, NULL, concat('POINT(', toString(number), ' ', toString(number * number), ')')) AS g FROM numbers(6)) GROUP BY k ORDER BY k;

SELECT '-- Every row of a column';
SELECT number, asText(geometryExtent(arrayMap(i -> makePoint(i, number - i), range(number)))) FROM numbers(4);
SELECT asText(geometryExtent(materialize(['POINT(1 2)', 'POINT(3 4)']))) FROM numbers(2);
SELECT asText(geometryExtent([if(number = 1, NULL, 'POINT(1 2)'), 'POINT(3 4)'])) FROM numbers(3);

SELECT '-- Errors';
SELECT geometryExtent(['POINT(1 2)', 'POINT(inf 5)']); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryExtent([(1., 2.), (inf, 5.)]); -- { serverError BAD_ARGUMENTS }
SELECT geometryExtent(['POINT(1 2)', 'not a geometry']); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryExtent(['GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(5 5,6 7))']); -- { serverError BAD_ARGUMENTS }
SELECT geometryExtent('POINT(1 2)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryExtent(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryExtent(['POINT(1 2)'], ['POINT(1 2)']); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryExtent([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
