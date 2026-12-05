-- The arguments and the results of the functions with the names of PostGIS: what a geometry is, and when the result is NULL.

SELECT '-- A geometry is a value of a geometry data type';
SELECT asText((1, 2)::Point), asText([(0, 0), (1, 1)]::LineString), asText([(0, 0), (1, 1)]::MultiPoint);
SELECT asText([[(0, 0), (1, 1)], [(2, 2), (3, 3)]]::MultiLineString), asText([(0, 0), (4, 0), (4, 4), (0, 0)]::Ring);
SELECT asText([[(0, 0), (4, 0), (4, 4), (0, 0)]]::Polygon), asText([[[(0, 0), (4, 0), (4, 4), (0, 0)]]]::MultiPolygon);

SELECT '-- or of Geometry';
SELECT asText(readWKT('POINT(1 2)')), asText(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 0)))')), asText(g) FROM (SELECT readWKT('LINESTRING(0 0,1 1)') AS g);

SELECT '-- or a string with WKT, EWKT, WKB, EWKB, or EWKB in hexadecimal digits';
SELECT asText('POINT(1 2)'), asText('SRID=4326;POINT(1 2)'), asText(unhex('0101000000000000000000F03F0000000000000040'));
SELECT asText(unhex('0101000020E6100000000000000000F03F0000000000000040')), asText('0101000020E6100000000000000000F03F0000000000000040'), asText('0101000020e6100000000000000000f03f0000000000000040');
SELECT asText(toFixedString('POINT(1 2)', 10)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- Only a string has a spatial reference identifier';
SELECT srid('SRID=4326;POINT(1 2)'), srid('0101000020E6100000000000000000F03F0000000000000040'), srid('POINT(1 2)'), srid((1, 2)::Point), srid(readWKT('POINT(1 2)'));
SELECT setSRID((1, 2)::Point, 4326), asEWKT(setSRID((1, 2)::Point, 4326)), asEWKT(setSRID('SRID=4326;POINT(1 2)', 0)), srid(setSRID('POINT(1 2)', 3857));

SELECT '-- The names of PostGIS are aliases in any letter case';
SELECT ST_AsText('POINT(1 2)'), st_astext('POINT(1 2)'), St_AsText('POINT(1 2)'), ST_SRID('SRID=4326;POINT(1 2)'), st_area('POLYGON((0 0,4 0,4 4,0 0))'), ST_LENGTH('LINESTRING(0 0,3 4)');
SELECT name, alias_to FROM system.functions WHERE name IN ('ST_AsText', 'ST_SRID', 'ST_Area', 'ST_PointN', 'ST_FlipCoordinates') ORDER BY name;

SELECT '-- With geometry data types and without Nullable there is no NULL: the result has a plain type';
SELECT toTypeName(asText((1, 2)::Point)), toTypeName(srid((1, 2)::Point)), toTypeName(convexHullCartesian([(0, 0), (1, 1)]::LineString)), toTypeName(generatePoints([[(0, 0), (4, 0), (4, 4), (0, 0)]]::Polygon, 2, 1));

SELECT '-- With Geometry or a string a row can be NULL: a number or a string is Nullable, and a geometry is Geometry';
SELECT toTypeName(asText(readWKT('POINT(1 2)'))), toTypeName(asText('POINT(1 2)')), toTypeName(srid('POINT(1 2)')), toTypeName(generatePoints('POLYGON((0 0,4 0,4 4,0 0))', 2, 1));
SELECT asText(g), srid(g), asText(convexHullCartesian(g)) FROM (SELECT arrayJoin([readWKT('POINT(1 2)'), NULL, readWKT('LINESTRING(0 0,1 1)')]) AS g);
SELECT asText(s), srid(s), asText(convexHullCartesian(s)) FROM (SELECT arrayJoin(['POINT(1 2)', NULL, 'SRID=3857;LINESTRING(0 0,1 1)']) AS s);

SELECT '-- NULL of any argument gives NULL';
SELECT asText(NULL), toTypeName(asText(NULL)), asText('POINT(1.23456 2)', NULL), toTypeName(asText((1.5, 2)::Point, NULL)), asText((1.23456, 2)::Point, CAST(NULL AS Nullable(Int32)));
SELECT asText(convexHullCartesian(NULL)), toTypeName(convexHullCartesian(NULL)), asText(simplify('LINESTRING(0 0,1 1,2 2)', NULL)), asText(simplify('LINESTRING(0 0,1 1,2 2)', CAST(NULL AS Nullable(Float64))));
SELECT asText(simplify(s, t)) FROM (SELECT arrayJoin(['LINESTRING(0 0,1 0.1,2 0)', NULL]) AS s, arrayJoin([1, NULL]) AS t);

SELECT '-- Constant and non-constant arguments';
SELECT asText(s, d) FROM (SELECT arrayJoin(['POINT(1.23456789 2)', 'LINESTRING(0 0,1.5 1.25)']) AS s, arrayJoin([0, 2, 15]) AS d) ORDER BY s, d;
SELECT asText(materialize('POINT(1 2)')), asText(materialize((1, 2)::Point)), asText(toLowCardinality('POINT(1 2)')), asText(toNullable('POINT(1 2)'));
SELECT count(), uniqExact(asText(p)) FROM (SELECT (number, number + 1)::Point AS p FROM numbers(1000));

SELECT '-- The writers print a ring as it is stored, the functions that calculate get it closed, and a NaN point is the empty point';
SELECT asText([[(0, 0), (4, 0), (4, 4)]]::Polygon), asText([(0, 0), (4, 0), (4, 4)]::Ring), asText((nan, nan)::Point), asText('POINT EMPTY'), asText(geometryFromText('POINT EMPTY'));
SELECT asText(convexHullCartesian([[(0, 0), (4, 0), (4, 4)]]::Polygon)), asText(convexHullCartesian('MULTIPOINT EMPTY')), asText(convexHullCartesian((nan, nan)::Point));

SELECT '-- A coordinate that is not finite is refused by the functions that calculate';
SELECT convexHullCartesian((1, inf)::Point); -- { serverError BAD_ARGUMENTS }
SELECT convexHullCartesian([(0, 0), (nan, 1)]::LineString); -- { serverError BAD_ARGUMENTS }
SELECT convexHullCartesian('LINESTRING(0 0,1 1e400)'); -- { serverError BAD_ARGUMENTS }
SELECT convexHullCartesian('LINESTRING(0 0,nan 1)'); -- { serverError BAD_ARGUMENTS }
SELECT convexHullCartesian(readWKT('LINESTRING(0 0,1 1)')), convexHullCartesian(g) FROM (SELECT [(0, 0), (inf, 1)]::LineString::Geometry AS g); -- { serverError BAD_ARGUMENTS }
SELECT asText([(0, 0), (inf, 1)]::LineString), asText((1, -inf)::Point), asText('LINESTRING(0 0,1 1e400)'), asText('LINESTRING(0 0,nan 1)');

SELECT '-- The functions that existed before take the same geometries';
SELECT areaCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))'), perimeterCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))'), lengthCartesian('LINESTRING(0 0,3 4)'), toTypeName(areaCartesian('POINT(1 2)'));
SELECT areaCartesian(s) FROM (SELECT arrayJoin(['POLYGON((0 0,4 0,4 4,0 4,0 0))', NULL, 'POINT(1 2)']) AS s);
SELECT pointN('LINESTRING(0 0,1 1,2 2)', 2), toTypeName(pointN('LINESTRING(0 0,1 1,2 2)', 2)), exteriorRing('POLYGON((0 0,4 0,4 4,0 0),(1 1,2 1,2 2,1 1))'), interiorRingN('POLYGON((0 0,4 0,4 4,0 0),(1 1,2 1,2 2,1 1))', 1);
SELECT flipCoordinates('POINT(1 2)'), toTypeName(flipCoordinates('POINT(1 2)')), asText(flipCoordinates('LINESTRING(1 2,3 4)'));
SELECT pointN(s, 1), flipCoordinates(s), exteriorRing(s) FROM (SELECT arrayJoin(['LINESTRING(0 0,1 1)', NULL, 'POLYGON((0 0,4 0,4 4,0 0))']) AS s);
SELECT pointN(CAST(NULL AS Nullable(String)), 1), flipCoordinates(CAST(NULL AS Nullable(String))), areaCartesian(CAST(NULL AS Nullable(String)));

SELECT '-- A String alternative of a Variant is a geometry as well';
SELECT flipCoordinates(CAST(if(number = 0, CAST((1., 2.), 'Point'), 'LINESTRING(3 4,5 6)'), 'Variant(Point, String)')) AS r, toTypeName(r) FROM numbers(2);
SELECT flipCoordinates(CAST(if(number = 0, CAST((1., 2.), 'Point'), 'x'), 'Variant(Point, String)')) FROM numbers(2); -- { serverError CANNOT_PARSE_TEXT }

SELECT '-- The area does not depend on the direction of the rings, and a hole is subtracted';
SELECT areaCartesian([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(1, 1), (2, 1), (2, 2), (1, 2), (1, 1)]]::Polygon), areaCartesian([[(0, 0), (0, 10), (10, 10), (10, 0), (0, 0)], [(1, 1), (1, 2), (2, 2), (2, 1), (1, 1)]]::Polygon), areaCartesian([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(1, 1), (1, 2), (2, 2), (2, 1), (1, 1)]]::Polygon), areaCartesian([(0, 0), (10, 0), (10, 10), (0, 10)]::Ring);
SELECT round(areaSpherical([[(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)]]::Polygon), 12), round(areaSpherical([[(0, 0), (0, 1), (1, 1), (1, 0), (0, 0)]]::Polygon), 12);

SELECT '-- The dictionary of a LowCardinality string always has an empty string, which is not a geometry and is not looked at';
SELECT asText(toLowCardinality(if(number = 1, NULL, 'POINT(1 2)'))) AS r, toTypeName(r) FROM numbers(3);
SELECT nPoints(toLowCardinality(materialize('LINESTRING(0 0,1 1)'))), asText(geometryReverse(toLowCardinality(materialize('LINESTRING(0 0,1 1)')))), distanceCartesian(toLowCardinality(materialize('POINT(1 2)')), toLowCardinality(if(number = 1, NULL, 'POINT(4 6)'))) FROM numbers(3);
SELECT asText(s) FROM (SELECT toLowCardinality(arrayJoin(['POINT(1 2)', '', 'POINT(3 4)'])) AS s); -- { serverError CANNOT_PARSE_TEXT }

SELECT '-- Errors';
SELECT asText(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT asText('POINT(1 2)', 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT asText(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText('POINT(1 2)', 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT asText('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(''); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(unhex('0102')); -- { serverError INCORRECT_DATA }
SELECT asText('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT areaCartesian('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT pointN('not a geometry', 1); -- { serverError CANNOT_PARSE_TEXT }
SELECT pointN(1, 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A ring without points in a polygon does not exist, as PostGIS leaves such rings out when it reads a geometry:
-- the first ring that has points is the exterior one.
SELECT asText(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon)), nRings(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon)), areaCartesian(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon));
SELECT asText(CAST([[(0, 0), (9, 0), (9, 9), (0, 0)], [], [(2, 1), (3, 1), (3, 2), (2, 1)]] AS Polygon)), numInteriorRings(CAST([[(0, 0), (9, 0), (9, 9), (0, 0)], [], [(2, 1), (3, 1), (3, 2), (2, 1)]] AS Polygon)), areaCartesian(CAST([[(0, 0), (9, 0), (9, 9), (0, 0)], [], [(2, 1), (3, 1), (3, 2), (2, 1)]] AS Polygon));
SELECT asText(CAST([[], []] AS Polygon)), geometryIsEmpty(CAST([[], []] AS Polygon)), nRings(CAST([[], []] AS Polygon));
SELECT asText(CAST([[[], [(0, 0), (4, 0), (4, 4), (0, 0)]], [[]], [[(5, 5), (6, 5), (6, 6), (5, 5)], []]] AS MultiPolygon)), nRings(CAST([[[], [(0, 0), (4, 0), (4, 4), (0, 0)]], [[]], [[(5, 5), (6, 5), (6, 6), (5, 5)], []]] AS MultiPolygon)), numGeometries(CAST([[[], [(0, 0), (4, 0), (4, 4), (0, 0)]], [[]], [[(5, 5), (6, 5), (6, 6), (5, 5)], []]] AS MultiPolygon));
SELECT asText(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon)::Geometry), hex(asBinary(CAST([[], [(0, 0), (1, 0), (1, 1), (0, 0)]] AS Polygon))) = hex(asBinary('POLYGON((0 0,1 0,1 1,0 0))'));
SELECT equalsCartesian(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon), 'POLYGON((0 0,4 0,4 4,0 0))'), asText(geometryTranslate(CAST([[], [(0, 0), (4, 0), (4, 4), (0, 0)]] AS Polygon), 1, 1));
