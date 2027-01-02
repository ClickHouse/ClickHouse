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

SELECT '-- A geometry argument that is not the geometry itself (the box, the origin, the factors): a collection there is its points';
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', 'GEOMETRYCOLLECTION(POINT(2 2),POINT(8 8))')), ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', 'MULTIPOINT(2 2,8 8)')), ST_AsText(ST_ClipByBox2D('GEOMETRYCOLLECTION(POINT(1 1),POINT(5 5),LINESTRING(0 0,10 10))', 'GEOMETRYCOLLECTION(POINT(2 2),LINESTRING(8 8,7 7))')), ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', 'GEOMETRYCOLLECTION EMPTY'));
SELECT ST_AsText(ST_Scale('POINT(3 3)', 'POINT(2 2)', 'GEOMETRYCOLLECTION(POINT(1 1),POINT(2 2))')), ST_AsText(ST_Scale('POINT(3 3)', 'POINT(2 2)', 'MULTIPOINT(1 1,2 2)')), ST_AsText(ST_Scale('GEOMETRYCOLLECTION(POINT(3 3),LINESTRING(0 0,1 1))', 'POINT(2 2)', 'POINT(1 1)')), ST_AsText(ST_Scale('GEOMETRYCOLLECTION(POINT(3 3),LINESTRING(0 0,1 1))', 'POINT(2 2)', 'GEOMETRYCOLLECTION(POINT(1 1))'));
SELECT ST_AsText(ST_Rotate('GEOMETRYCOLLECTION(POINT(3 3),LINESTRING(0 0,1 1))', pi(), 'POINT(1 1)'), 6), ST_AsText(ST_SnapToGrid('GEOMETRYCOLLECTION(POINT(3.3 3.3),LINESTRING(0.2 0.2,5.7 5.7))', 'POINT(0.5 0.5)', 1, 1, 1, 1));
SELECT ST_Scale('POINT(3 3)', 'GEOMETRYCOLLECTION(POINT(2 2),POINT(3 3))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Rotate('GEOMETRYCOLLECTION(POINT(3 3))', pi(), 'GEOMETRYCOLLECTION(POINT(1 1),POINT(2 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid('POINT(3.3 3.3)', 'GEOMETRYCOLLECTION(POINT(0.5 0.5),POINT(1 1))', 1, 1, 1, 1); -- { serverError BAD_ARGUMENTS }

SELECT '-- The grids cover the bounding box of a collection';
SELECT length(ST_SquareGrid(1, 'GEOMETRYCOLLECTION(POINT(0.5 0.5),POINT(1.5 0.5))')), length(ST_SquareGrid(1, 'MULTIPOINT(0.5 0.5,1.5 0.5)')), length(ST_HexagonGrid(1, 'GEOMETRYCOLLECTION(POINT(0.5 0.5),LINESTRING(1.5 0.5,3 3))')), length(ST_HexagonGrid(1, 'MULTIPOINT(0.5 0.5,1.5 0.5,3 3)')), length(ST_SquareGrid(1, 'GEOMETRYCOLLECTION EMPTY')), length(ST_SquareGrid(1, readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(0.5 0.5),POINT(1.5 0.5))'))), length(ST_HexagonGrid(1, readWKT('GEOMETRYCOLLECTION(POINT(0.5 0.5),POINT(1.5 0.5))')));

SELECT '-- The circles: the members of a collection are the obstacles of the largest empty circle, also for the inscribed circle';
SELECT ST_LargestEmptyCircle('GEOMETRYCOLLECTION(POINT(0 0),POINT(6 0),POINT(6 8),POINT(0 8))'), ST_LargestEmptyCircle('MULTIPOINT(0 0,6 0,6 8,0 8)'), ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(POINT(0 0),POINT(6 0),POINT(6 8),POINT(0 8))'), ST_MaximumInscribedCircle(readWKTGeometryCollection('GEOMETRYCOLLECTION(POINT(0 0),POINT(6 0),POINT(6 8),POINT(0 8))'));
SELECT ST_LargestEmptyCircle('GEOMETRYCOLLECTION(POLYGON((0 0,10 0,10 4,0 4,0 0)),POLYGON((20 0,26 0,26 6,20 6,20 0)))'), ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(POLYGON((0 0,10 0,10 4,0 4,0 0)),POLYGON((20 0,26 0,26 6,20 6,20 0)))'), ST_MaximumInscribedCircle('MULTIPOLYGON(((0 0,10 0,10 4,0 4,0 0)),((20 0,26 0,26 6,20 6,20 0)))'), ST_LargestEmptyCircle('GEOMETRYCOLLECTION(LINESTRING(0 0,0 8),LINESTRING(6 0,6 8))');
SELECT ST_LargestEmptyCircle('GEOMETRYCOLLECTION EMPTY'), ST_MaximumInscribedCircle('GEOMETRYCOLLECTION EMPTY'), ST_LargestEmptyCircle('MULTIPOINT(0 0,6 0,6 8,0 8)', 1, 'GEOMETRYCOLLECTION(POLYGON((1 1,5 1,5 7,1 7,1 1)))');
-- Points, lines and polygons together: the polygons with their insides, also where they overlap. (The same circles as in PostGIS.)
SELECT ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(10 0,10 10),POLYGON((0 8,2 8,2 10,0 10,0 8)))'), ST_LargestEmptyCircle('GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(10 0,10 10),POLYGON((0 8,2 8,2 10,0 10,0 8)))', 0.001);
WITH 'GEOMETRYCOLLECTION(POLYGON((0 0,6 0,6 6,0 6,0 0)),POLYGON((4 4,10 4,10 10,4 10,4 4)),POINT(20 0),POINT(0 20),LINESTRING(18 18,20 20))' AS c
SELECT ST_LargestEmptyCircle(c, 0.01), ST_LargestEmptyCircle(c, 0.01, 'POLYGON((0 0,30 0,30 30,0 30,0 0))'), ST_MaximumInscribedCircle(c), ST_MaximumInscribedCircle(readWKTGeometryCollection(c)), ST_MaximumInscribedCircle(readWKT(c));
SELECT ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(MULTIPOINT((1 1),(9 2)),MULTILINESTRING((0 10,10 10),(0 0,0 3)),MULTIPOLYGON(((4 4,6 4,6 6,4 6,4 4)),((7 7,8 7,8 8,7 8,7 7))))'), ST_LargestEmptyCircle('GEOMETRYCOLLECTION(POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),POINT(5 5),LINESTRING(20 0,20 10))', 0.01);
-- All the members on one line: the first point of the first member that has one.
SELECT ST_LargestEmptyCircle('GEOMETRYCOLLECTION(POINT(5 5),LINESTRING(0 0,1 1))'), ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(POINT EMPTY,LINESTRING(2 2,1 1),POINT(5 5))'), ST_MaximumInscribedCircle('GEOMETRYCOLLECTION(POINT(3 3),POLYGON((0 0,1 1,2 2,0 0)))');
-- A collection as the boundary: its polygons are united; with other members it is not implemented.
SELECT ST_LargestEmptyCircle('MULTIPOINT(0 0,6 0,6 8,0 8)', 0.01, 'GEOMETRYCOLLECTION(POLYGON((0 0,30 0,30 8,0 8,0 0)),POLYGON((20 0,40 0,40 8,20 8,20 0)))').3;
SELECT ST_LargestEmptyCircle('MULTIPOINT(0 0,6 0,6 8,0 8)', 0.01, 'GEOMETRYCOLLECTION(POLYGON((0 0,30 0,30 8,0 8,0 0)),POINT(50 50))'); -- { serverError NOT_IMPLEMENTED }

SELECT '-- The pieces of every member of a collection that is cut; the offset curve of a collection of lines';
SELECT arrayMap(x -> ST_AsText(x), ST_Split('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),POLYGON((0 2,10 2,10 4,0 4,0 2)))', 'LINESTRING(5 -5,5 10)')), arrayMap(x -> ST_AsText(x), ST_Split('GEOMETRYCOLLECTION(MULTILINESTRING((0 0,10 0),(0 1,10 1)),LINESTRING(0 5,10 5))', 'POINT(5 0)')), ST_Split('GEOMETRYCOLLECTION EMPTY', 'LINESTRING(5 -5,5 10)'), arrayMap(x -> ST_AsText(x), ST_Split(readWKTGeometryCollection('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(0 5,10 5))'), 'LINESTRING(50 -5,50 10)'));
SELECT ST_Split('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),POINT(5 5))', 'LINESTRING(5 -5,5 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split('LINESTRING(0 0,10 0)', 'GEOMETRYCOLLECTION(LINESTRING(5 -5,5 10),LINESTRING(7 -5,7 10))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(5 -5,5 5))', 1)), ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(5 -5,5 5))', 1)), ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION(MULTILINESTRING((0 0,10 0),(0 5,10 5)),LINESTRING(0 9,5 9))', 1)), ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0))', 1)), ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION EMPTY', 1));
SELECT ST_OffsetCurve('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),POINT(0 5))', 1); -- { serverError BAD_ARGUMENTS }
-- With the distance zero a collection is returned as it is, as every geometry is: its polygons are not united, and its members can be of any kinds.
WITH 'GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((2 0,6 0,6 4,2 4,2 0)))' AS g, 'GEOMETRYCOLLECTION(POINT(0 5),LINESTRING(0 0,10 0))' AS h
SELECT ST_AsText(ST_OffsetCurve(g, 0)), ST_AsText(ST_OffsetCurve(g, 0, 'join=round')), ST_AsText(ST_OffsetCurve(h, 0)), ST_AsText(ST_OffsetCurve(readWKTGeometryCollection(g), 0)), ST_AsText(ST_OffsetCurve(readWKT(h), 0, 'quad_segs=2')), ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION(LINESTRING EMPTY)', 1, 'no such parameter'));
SELECT number, ST_AsText(ST_OffsetCurve('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(0 5,10 5))', number::Float64)), ST_AsText(ST_OffsetCurve(materialize('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(0 5,10 5))'), number::Float64, 'join=mitre')) FROM numbers(3) ORDER BY number;
SELECT ST_OffsetCurve('GEOMETRYCOLLECTION(POINT(0 5),LINESTRING(0 0,10 0))', if(number = 1, 1., 0.)) FROM numbers(2); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 0)))', 1); -- { serverError BAD_ARGUMENTS }

SELECT '-- Nothing covers an empty geometry';
SELECT ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION EMPTY'), ST_CoveredBy('GEOMETRYCOLLECTION EMPTY', 'POINT(1 1)'), ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY)'), ST_Covers('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 1))'), ST_DFullyWithin('POINT(1 1)', 'GEOMETRYCOLLECTION EMPTY', 5), ST_DFullyWithin('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT EMPTY,POINT(2 2))', 5);

SELECT '-- The geometries of an array: the members of a collection are among them';
SELECT ST_AsText(ST_Collect(['GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,3 4))', 'POINT(5 6)', 'GEOMETRYCOLLECTION EMPTY'])), ST_AsText(ST_Collect(['MULTIPOINT((1 2),(3 4))', 'MULTIPOINT((5 6))'])), ST_AsText(ST_Collect(['POINT(1 2)', 'POINT(3 4)'])), ST_AsText(ST_Collect([]::Array(String)));
SELECT ST_AsText(ST_Union(['GEOMETRYCOLLECTION(POINT(50 50),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 'GEOMETRYCOLLECTION(POLYGON((2 2,6 2,6 6,2 6,2 2)),LINESTRING(5 5,9 9))'])), ST_AsText(ST_Extent(['GEOMETRYCOLLECTION(POINT(50 50),LINESTRING(0 0,3 4))', 'POINT(-5 -5)'])), arrayMap(x -> ST_AsText(x), ST_Polygonize(['GEOMETRYCOLLECTION(LINESTRING(0 0,4 0,4 4),LINESTRING(4 4,0 0))']));

SELECT '-- The lines and the rings of all members are simplified together: a line of one member does not cross another member';
WITH 'GEOMETRYCOLLECTION(LINESTRING(0 0,5 5,10 0),LINESTRING(5 -1,5 1))' AS c, 'MULTILINESTRING((0 0,5 5,10 0),(5 -1,5 1))' AS m
SELECT ST_AsText(ST_SimplifyPreserveTopology(c, 6)), ST_AsText(ST_SimplifyPreserveTopology(m, 6)), ST_AsText(ST_SimplifyPreserveTopology(readWKTGeometryCollection(c), 6)), ST_AsText(ST_SimplifyPreserveTopology(readWKT(c), 6));
-- A point is in the way of no line; a ring of a polygon is, and a line in a notch of a polygon keeps the notch. (The results of PostGIS.)
SELECT ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(LINESTRING(0 0,5 5,10 0),POINT(5 1))', 6)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(LINESTRING(0 0,5 5,10 0),POLYGON((4 0.5,6 0.5,6 2,4 2,4 0.5)))', 6));
SELECT ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(POLYGON((0 0,0 10,5 6,10 10,10 0,5 0.3,0 0)),LINESTRING(5 7,5 9),POINT(1 1))', 100)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(POLYGON((0 0,0 10,5 6,10 10,10 0,5 0.3,0 0)),POINT(1 1))', 100)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(POLYGON((0 0,0 10,5 6,10 10,10 0,5 0.3,0 0)),POLYGON((4 7,6 7,6 9,4 9,4 7)))', 100));
-- The members are simplified in their order, also the lines after the one that is in the way. A multi-geometry of one element
-- is the element. The empty members are left out, but a collection without points is returned as it is, before the tolerance is looked at.
SELECT ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(LINESTRING(5 -1,5 1),LINESTRING(0 0,5 5,10 0),LINESTRING(0 3,1 3.2,2 3))', 6)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(MULTILINESTRING((0 0,5 5,10 0)),MULTIPOLYGON(((20 0,20 10,25 10.2,30 10,30 0,25 0.3,20 0))),MULTIPOINT((1 1)),LINESTRING EMPTY)', 1)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(POLYGON EMPTY,LINESTRING(0 0,1 0.1,2 0),MULTIPOINT EMPTY)', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(LINESTRING EMPTY,POINT EMPTY)', -1)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION EMPTY', -1)), ST_AsText(ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(MULTIPOINT((1 1),(2 2)),MULTILINESTRING((0 0,1 0.1,2 0),(5 5,6 5.1,7 5)))', 1));
SELECT ST_SimplifyPreserveTopology('GEOMETRYCOLLECTION(LINESTRING(0 0,1 0.1,2 0))', -1); -- { serverError BAD_ARGUMENTS }

SELECT '-- The clusters: a collection among the geometries of an array is one geometry';
SELECT ST_ClusterDBSCAN(['GEOMETRYCOLLECTION(POINT(0 0),POINT(10 0))', 'POINT(1 0)', 'POINT(11 0)', 'POINT(50 50)', 'GEOMETRYCOLLECTION EMPTY'], 1.5, 3), ST_ClusterDBSCAN(['GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((3 3,8 3,8 8,3 8,3 3)))', 'POINT(9 8)', 'POINT(-1 0)', 'POINT(50 50)', 'GEOMETRYCOLLECTION(POINT EMPTY)'], 1.5, 2);
SELECT ST_ClusterIntersectingWin(['GEOMETRYCOLLECTION(LINESTRING(0 0,4 4),LINESTRING(10 0,14 4))', 'POINT(2 2)', 'LINESTRING(12 0,12 5)', 'POINT(50 50)', 'GEOMETRYCOLLECTION EMPTY']), ST_ClusterWithinWin(['GEOMETRYCOLLECTION(LINESTRING(0 0,4 4),LINESTRING(10 0,14 4))', 'POINT(2 3)', 'LINESTRING(15 0,15 5)', 'POINT(50 50)', NULL], 1), clusterIntersecting(['GEOMETRYCOLLECTION(POINT(1 2))', 'POINT(1 2)']);
-- The centroid of a collection is the one of its members of the highest dimension: of the line here, and it is the point (1, 0).
SELECT ST_ClusterKMeans(['GEOMETRYCOLLECTION(POINT(100 100),LINESTRING(0 0,2 0))', 'POINT(1 0)', 'POINT(100 101)', 'POINT(99 100)'], 2), ST_ClusterKMeans(['GEOMETRYCOLLECTION(POINT(0 0),POINT(200 200))', 'POINT(1 0)', 'POINT(100 101)', 'POINT(99 100)'], 2);
SELECT clusterIntersecting([readWKT('GEOMETRYCOLLECTION(LINESTRING(0 0,4 4),LINESTRING(10 0,14 4))'), readWKT('POINT(2 2)'), readWKT('POINT(12 2)'), readWKT('POINT(7 7)')]);
SELECT clusterWithin(['GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(5 5,6 6))', 'POINT(1 0)'], 1.5); -- { serverError NOT_IMPLEMENTED }

SELECT '-- A string with a collection in the functions that are older than the functions with the names of PostGIS';
SELECT wkt(flipCoordinates('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))')), exteriorRing('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 0)))'), pointN('GEOMETRYCOLLECTION(LINESTRING(0 0,3 5))', 1);
