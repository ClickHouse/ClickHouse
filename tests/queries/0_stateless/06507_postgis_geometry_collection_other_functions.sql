-- The other functions with the names of PostGIS for collections of geometries of different types: the identifier
-- of the spatial reference system, the buffer, the validity, the summary, the cutting, and the arrays of geometries.

SELECT '-- The spatial reference identifier';
SELECT ST_SRID('SRID=4326;GEOMETRYCOLLECTION(POINT(1 2))'), ST_SRID('GEOMETRYCOLLECTION(POINT(1 2))'), ST_SRID(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(1 2))'));
SELECT ST_AsEWKT(ST_SetSRID('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4))', 3857)), ST_AsEWKT(ST_SetSRID(readWKT('GEOMETRYCOLLECTION EMPTY'), 4326));
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 4326), 3857), 3);
SELECT ST_AsText(geometryTransform('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 4326, 3857), 3), ST_AsText(ST_Transform('SRID=4326;GEOMETRYCOLLECTION(POINT(10 1))', '+proj=merc +a=6378137 +b=6378137 +units=m'), 3);
SELECT ST_Transform('GEOMETRYCOLLECTION(POINT(10 1))', 3857); -- { serverError BAD_ARGUMENTS }

SELECT '-- The buffer is the union of the buffers of the members';
SELECT ST_AsText(ST_Buffer('GEOMETRYCOLLECTION(POINT(10 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 1, 1)), ST_AsText(ST_Buffer('GEOMETRYCOLLECTION(POINT(3 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 1, 1));
SELECT ST_AsText(ST_Buffer('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 0)), ST_AsText(ST_Buffer('GEOMETRYCOLLECTION EMPTY', 1)), ST_AsText(ST_Buffer('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 0))', 1, 'quad_segs=1 endcap=flat'));

SELECT '-- The validity and the summary';
SELECT ST_IsValid(c), ST_IsValidReason(c), ST_IsValidDetail(c)
FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(1 1),POLYGON((0 0,4 0,4 4,0 0)))', 'GEOMETRYCOLLECTION(POINT(1 1),POLYGON((0 0,4 4,4 0,0 4,0 0)),POLYGON((10 10,14 14,14 10,10 14,10 10)))', 'GEOMETRYCOLLECTION EMPTY']) AS c);
SELECT ST_Summary('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,1 2),(4 3,6 3,6 4,4 3)),MULTIPOINT((1 1),(2 2)),MULTIPOLYGON(((0 0,1 0,1 1,0 0))))') FORMAT TSVRaw;
SELECT ST_Summary('GEOMETRYCOLLECTION EMPTY'), ST_Summary('GEOMETRYCOLLECTION(POINT(1 1))') FORMAT TSVRaw;

SELECT '-- Every member, and the members of the highest dimension';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),POINT(1 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2)))' AS c
SELECT ST_AsText(ST_ClipByBox2D(c, ST_MakeEnvelope(0, 0, 5, 5))), ST_AsText(ST_ClipByBox2D('GEOMETRYCOLLECTION(POINT(10 1))', ST_MakeEnvelope(0, 0, 5, 5))), ST_AsText(ST_ReducePrecision('GEOMETRYCOLLECTION(POINT(10.4 1.4),LINESTRING(0 0,3.3 5.4),POLYGON((0 0,4.2 0,4.2 4.2,0 4.2,0 0)))', 1));
SELECT arrayMap(x -> ST_AsText(x), ST_Subdivide('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,1 1,2 0,3 1,4 0,5 1,6 0),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 5));
SELECT ST_AsText(ST_TriangulatePolygon('GEOMETRYCOLLECTION(POINT(10 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))')), ST_AsText(ST_Simplify('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,0.001 0.001),POLYGON((0 0,0.001 0,0.001 0.001,0 0)))', 1)), ST_AsText(ST_Translate('GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 1),LINESTRING EMPTY)', 1, 1));

SELECT '-- Nothing covers an empty geometry';
SELECT ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION EMPTY'), ST_CoveredBy('GEOMETRYCOLLECTION EMPTY', 'POINT(1 1)'), ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY)'), ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 1))'), ST_DFullyWithin('POINT(1 1)', 'GEOMETRYCOLLECTION EMPTY', 5), ST_DFullyWithin('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY,POINT(2 2))', 5);

SELECT '-- The geometries of an array: the members of a collection are among them';
SELECT ST_AsText(ST_Collect(['GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4))', 'POINT(5 6)', 'GEOMETRYCOLLECTION EMPTY'])), ST_AsText(ST_Collect(['MULTIPOINT((1 2),(3 4))', 'MULTIPOINT((5 6))'])), ST_AsText(ST_Collect(['POINT(1 2)', 'POINT(3 4)'])), ST_AsText(ST_Collect([]::Array(String)));
SELECT ST_AsText(ST_Union(['GEOMETRYCOLLECTION(POINT(50 50),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 'GEOMETRYCOLLECTION(POLYGON((2 2,6 2,6 6,2 6,2 2)),LINESTRING(5 5,9 9))'])), ST_AsText(ST_Extent(['GEOMETRYCOLLECTION(POINT(50 50),LINESTRING(0 0,3 4))', 'POINT(-5 -5)'])), arrayMap(x -> ST_AsText(x), ST_Polygonize(['GEOMETRYCOLLECTION(LINESTRING(0 0,4 0,4 4),LINESTRING(4 4,0 0))']));
-- A function of the elements of an array does not take a collection for an element.
SELECT clusterIntersecting(['GEOMETRYCOLLECTION(POINT(1 2))', 'POINT(1 2)']); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- A string with a collection in the functions that are older than the functions with the names of PostGIS';
SELECT wkt(flipCoordinates('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))')), exteriorRing('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 0)))'), pointN('GEOMETRYCOLLECTION(LINESTRING(0 0,3 5))', 1);
