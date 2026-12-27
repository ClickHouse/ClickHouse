-- The functions of geometries with a `GeometryCollection`: `flipCoordinates` and the measures support it,
-- and the functions that do not support it say so with a type error instead of a wrong result.

-- { echoOn }

-- `flipCoordinates` flips every member.
SELECT flipCoordinates(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 4,5 6),POLYGON((0 1,2 3,4 5,0 1)))')) AS f, toTypeName(f), wkt(f);
SELECT flipCoordinates(readWKT('GEOMETRYCOLLECTION(POINT(1 2),MULTIPOINT(3 4,5 6))')) AS f, toTypeName(f), variantType(f), wkt(f);
SELECT wkt(flipCoordinates(readWKT(arrayJoin(['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'LINESTRING(5 6,7 8)']))));

-- The area, the perimeter and the length of a collection are the sums over its members.
SELECT areaCartesian(c), perimeterCartesian(c), lengthCartesian(c), round(areaSpherical(c), 9), round(perimeterSpherical(c), 9)
FROM (SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4),POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((10 0,11 0,11 1,10 0)))') AS c);
SELECT areaCartesian(c), perimeterCartesian(c), lengthCartesian(c), areaSpherical(c), perimeterSpherical(c)
FROM (SELECT readWKTGeometryCollection(arrayJoin(['GEOMETRYCOLLECTION(POINT(1 2))', 'GEOMETRYCOLLECTION EMPTY'])) AS c);

-- A value of the type `GeometryCollection`.
SELECT polygonAreaCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonPerimeterCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonConvexHullCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonsDistanceCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), [[(4., 3.), (5., 3.), (5., 4.), (4., 3.)]]::Polygon); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonsEqualsCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryIntersectCartesian(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), [(1., 2.)]::MultiPoint); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT svg(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT MVTEncodeGeom(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(13.4 52.5))'), 10, 550, 335); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT pointN(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'), 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- `groupConvexHull` reports every unsupported type of the argument with `BAD_ARGUMENTS`.
SELECT groupConvexHull(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError BAD_ARGUMENTS }

-- A `Geometry` with a collection.
SELECT areaCartesian(c), perimeterCartesian(c), lengthCartesian(c), round(areaSpherical(c), 9), round(perimeterSpherical(c), 9)
FROM (SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4),POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((10 0,11 0,11 1,10 0)))') AS c);
SELECT polygonAreaCartesian(readWKT('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonConvexHullCartesian(readWKT('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryIntersectCartesian(readWKT('GEOMETRYCOLLECTION(POINT(1 2))'), readWKT('POINT(1 2)')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT svg(readWKT('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT MVTEncodeGeom(readWKT('GEOMETRYCOLLECTION(POINT(13.4 52.5))'), 10, 550, 335); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT groupConvexHull(readWKT('GEOMETRYCOLLECTION(POINT(1 2))')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The accessors return NULL for a geometry of another type, and a collection is not an exception.
SELECT pointN(readWKT('GEOMETRYCOLLECTION(LINESTRING(1 2,3 4))'), 1), exteriorRing(readWKT('GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)))'));

-- A `Geometry` column without collections is not affected by the alternative.
SELECT wkt(g), perimeterCartesian(g), lengthCartesian(g)
FROM (SELECT readWKT(arrayJoin(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,3 4)', 'MULTIPOINT((0 0),(1 0),(0 1))'])) AS g);
-- And a row with a collection among the other rows has its own value, or is an error in a function without collections.
SELECT areaCartesian(g) FROM (SELECT readWKT(arrayJoin(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POINT(9 9),POLYGON((0 0,1 0,1 1,0 0)))'])) AS g);
SELECT polygonAreaCartesian(g) FROM (SELECT readWKT(arrayJoin(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)))'])) AS g); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A NULL member is not a geometry: the functions that write a collection do not accept it.
SELECT wkt(CAST([NULL], 'GeometryCollection')); -- { serverError BAD_ARGUMENTS }
SELECT wkb(CAST([NULL], 'GeometryCollection')); -- { serverError BAD_ARGUMENTS }
SELECT formatRow('GeoJSON', CAST([NULL], 'GeometryCollection') AS geometry); -- { serverError BAD_ARGUMENTS }
