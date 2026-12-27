-- The functions with the names of PostGIS for a collection of geometries of different types (`GEOMETRYCOLLECTION`):
-- the members, the functions that are applied to every member, and the measures that are summed over the members.

SELECT '-- The members';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_GeometryType(c), ST_NumGeometries(c), ST_AsText(ST_GeometryN(c, 1)), ST_AsText(ST_GeometryN(c, 3)), ST_AsText(ST_GeometryN(c, 4));
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_IsCollection(c), ST_IsEmpty(c), ST_Dimension(c), ST_CoordDim(c), ST_NPoints(c), ST_NRings(c), ST_IsClosed(c), ST_IsSimple(c), ST_IsValid(c);
SELECT ST_IsCollection(c), ST_IsEmpty(c), ST_Dimension(c), ST_NumGeometries(c), ST_NPoints(c), ST_IsClosed(c), ST_AsText(ST_GeometryN(c, 1))
FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT EMPTY)', 'GEOMETRYCOLLECTION(LINESTRING(0 0,1 1,1 0,0 0))', 'GEOMETRYCOLLECTION(MULTIPOINT((1 1),(2 2)))']) AS c);
SELECT ST_AsText(arrayJoin(ST_Dump('GEOMETRYCOLLECTION(POINT(10 1),MULTIPOINT((1 1),(2 2)),POLYGON((0 0,4 0,4 4,0 0)))')));
SELECT ST_AsText(ST_Points('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5),POLYGON((0 0,4 0,4 4,0 0)))')), length(ST_DumpPoints('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))'));
SELECT ST_AsText(ST_StartPoint('GEOMETRYCOLLECTION(LINESTRING(0 0,3 5),POINT(10 1))')), ST_AsText(ST_EndPoint('GEOMETRYCOLLECTION(LINESTRING(0 0,3 5))')), ST_NumPoints('GEOMETRYCOLLECTION(LINESTRING(0 0,3 5))');
SELECT ST_XMin(c), ST_YMin(c), ST_XMax(c), ST_YMax(c), ST_AsText(ST_Envelope(c)), ST_AsText(ST_ConvexHull(c)), ST_AsText(ST_Centroid(c)), ST_AsText(ST_PointOnSurface(c))
FROM (SELECT 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5),POLYGON((0 0,4 0,4 4,0 4,0 0)))' AS c);

-- The points of a collection without members have two coordinates as well.
SELECT ST_CoordDim('GEOMETRYCOLLECTION EMPTY'), ST_NDims(readWKTGeometryCollection('GEOMETRYCOLLECTION EMPTY')), ST_CoordDim(readWKT('GEOMETRYCOLLECTION EMPTY')), ST_CoordDim('GEOMETRYCOLLECTION(POINT EMPTY)'), ST_CoordDim(CAST(NULL AS Nullable(String)));

SELECT '-- Making and taking apart';
SELECT ST_AsText(ST_Collect('POINT(1 2)', 'LINESTRING(0 0,3 4)')), ST_AsText(ST_Collect('POINT(1 2)', 'POINT(3 4)')), ST_AsText(ST_Collect('GEOMETRYCOLLECTION(POINT(1 2))', 'POLYGON((0 0,4 0,4 4,0 0))'));
SELECT ST_AsText(ST_Collect(['POINT(1 2)', 'LINESTRING(0 0,3 4)', 'POLYGON((0 0,4 0,4 4,0 0))'])), ST_AsText(ST_Collect(['LINESTRING(0 0,3 4)', 'LINESTRING(5 5,6 6)']));
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5),POLYGON((0 0,4 0,4 4,0 0)),POINT(7 7),POLYGON((10 10,11 10,11 11,10 10)))' AS c
SELECT ST_AsText(ST_CollectionExtract(c)), ST_AsText(ST_CollectionExtract(c, 1)), ST_AsText(ST_CollectionExtract(c, 2)), ST_AsText(ST_CollectionExtract(c, 3));
SELECT ST_AsText(ST_CollectionExtract('GEOMETRYCOLLECTION EMPTY')), ST_AsText(ST_CollectionExtract('GEOMETRYCOLLECTION(POINT(1 2))', 2)), ST_AsText(ST_CollectionExtract('GEOMETRYCOLLECTION(POINT(1 2))', 4)); -- { serverError BAD_ARGUMENTS }
SELECT ST_AsText(ST_CollectionHomogenize(c))
FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(1 2))', 'GEOMETRYCOLLECTION(POINT(1 2),POINT(3 4))', 'GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 0)),POINT(1 2),LINESTRING(0 0,1 1),POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY']) AS c);
SELECT ST_AsText(ST_Multi('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))')), ST_AsText(ST_Normalize('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(3 3,0 0),POLYGON((0 0,4 0,4 4,0 0)),POINT(0 5))'));
-- The members that are equal keep their order, also in a collection of tens of thousands of members.
SELECT ST_AsText(ST_Normalize('GEOMETRYCOLLECTION(MULTIPOINT((1 0)),POINT(5 5),MULTIPOINT((1 0),(0 0)),MULTIPOINT((2 0)),LINESTRING(0 0,1 1),MULTIPOINT((1 0)))'));
SELECT ST_NumGeometries(n), ST_AsText(ST_GeometryN(n, 1)), ST_AsText(ST_GeometryN(n, 2)), ST_AsText(ST_GeometryN(n, 49999)), ST_AsText(ST_GeometryN(n, 50000)), cityHash64(ST_AsText(n))
FROM (SELECT ST_Normalize(concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(i -> concat('MULTIPOINT((', toString(intHash64(i) % 1009), ' 0))'), range(50000)), ','), ')')) AS n);
SELECT ST_OrderingEquals('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))', 'GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))'), ST_OrderingEquals('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))', 'GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),POINT(1 2))'), ST_OrderingEquals('GEOMETRYCOLLECTION(POINT(1 2))', 'POINT(1 2)');

SELECT '-- Every member';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((0 0,4 0,4 4,0 4,0 0)))' AS c
SELECT ST_AsText(ST_Translate(c, 1, 2)), ST_AsText(ST_Scale(c, 2, 0.5)), ST_AsText(ST_Reverse(c)), ST_AsText(ST_FlipCoordinates(c));
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((0 0,4 0,4 4,0 4,0 0)))' AS c
SELECT ST_AsText(ST_Affine(c, 1, 2, 3, 4, 5, 6)), ST_AsText(ST_ForcePolygonCW(c)), ST_AsText(ST_Force2D(c));
WITH 'GEOMETRYCOLLECTION(POINT(10.26 1.74),LINESTRING(0 0,0.1 0.1,3 5,3 5,7 2),POLYGON((0 0,2 0.01,4 0,4 4,0 4,0 0)))' AS c
SELECT ST_AsText(ST_SnapToGrid(c, 0.5)), ST_AsText(ST_Simplify(c, 0.5)), ST_AsText(ST_RemoveRepeatedPoints(c)), ST_AsText(ST_Segmentize('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,4 0))', 2));
SELECT ST_AsText(ST_MakeValid('GEOMETRYCOLLECTION(POINT(1 1),POLYGON((0 0,4 4,4 0,0 4,0 0)))')), ST_AsText(ST_ChaikinSmoothing('GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,4 0,4 4))'));
SELECT toTypeName(ST_Translate(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(10 1))'), 1, 2)), toTypeName(ST_Translate(readWKT('GEOMETRYCOLLECTION(POINT(10 1))'), 1, 2)), toTypeName(ST_Translate('GEOMETRYCOLLECTION(POINT(10 1))', 1, 2));

SELECT '-- Sums, the least and the greatest over the members';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 4),POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 1)),MULTILINESTRING((0 0,1 0),(5 5,5 7)))' AS c
SELECT ST_Area(c), ST_Length(c), ST_Perimeter(c), ST_NPoints(c), ST_NRings(c), round(areaSpheroid(c), 3), round(perimeterSpheroid(c), 3);
SELECT ST_Area(c), ST_Length(c), ST_Perimeter(c), ST_NPoints(c), ST_XMin(c), ST_Dimension(c) FROM (SELECT 'GEOMETRYCOLLECTION EMPTY' AS c);

SELECT '-- What has no meaning for a collection';
SELECT ST_NumPoints(c), ST_NumInteriorRings(c), ST_AsText(ST_EndPoint(c)), ST_AsText(ST_ExteriorRing(c)), ST_AsText(ST_PointN(c, 1)) FROM (SELECT 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 4),POLYGON((0 0,4 0,4 4,0 4,0 0)))' AS c);
SELECT ST_X('GEOMETRYCOLLECTION(POINT(10 1))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AddPoint('GEOMETRYCOLLECTION(LINESTRING(0 0,3 4))', 'POINT(5 5)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
