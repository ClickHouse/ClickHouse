-- The functions of the structure family: constructors, accessors, editors and affine transformations of geometries.
-- The test is generated: the reference of its first three parts is the output of PostGIS 3.7 for the same queries.

-- The queries that run on PostGIS as they are, with the strings cast to `geometry`: the reference is the result of PostGIS 3.7.
SELECT ST_AsText(ST_Point(1, 2));
SELECT ST_AsText(ST_MakePoint(-1.5, 2.25));
SELECT ST_AsText(ST_MakePoint(1, NULL));
SELECT ST_AsText(ST_MakeLine('POINT(1 2)', 'POINT(3 4)'));
SELECT ST_AsText(ST_MakeLine('POINT(1 2)', 'POINT(1 2)'));
SELECT ST_AsText(ST_MakeLine('LINESTRING(0 0,1 1)', 'LINESTRING(1 1,2 2)'));
SELECT ST_AsText(ST_MakeLine('LINESTRING(0 0,1 1)', 'LINESTRING(5 5,2 2)'));
SELECT ST_AsText(ST_MakeLine('LINESTRING(0 0,1 1)', 'POINT(1 1)'));
SELECT ST_AsText(ST_MakeLine('POINT(1 1)', 'LINESTRING(1 1,2 2)'));
SELECT ST_AsText(ST_MakeLine('POINT EMPTY', 'POINT(3 4)'));
SELECT ST_AsText(ST_MakeLine('POINT EMPTY', 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_MakeLine(NULL, 'POINT(3 4)'));
SELECT ST_AsText(ST_MakeLine('POINT(1 2)', NULL));
SELECT ST_AsText(ST_LineFromMultiPoint('MULTIPOINT((1 2),(3 4),(5 6))'));
SELECT ST_AsText(ST_LineFromMultiPoint('MULTIPOINT((1 2))'));
SELECT ST_AsText(ST_LineFromMultiPoint('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_LineFromMultiPoint(NULL));
SELECT ST_AsText(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)'));
SELECT ST_AsText(ST_Polygon('LINESTRING(0 0,10 0,10 10,0 0)', 4326));
SELECT ST_AsText(ST_MakePolygon(NULL));
SELECT ST_AsText(ST_MakeEnvelope(0, 0, 10, 5));
SELECT ST_AsText(ST_MakeEnvelope(10, 5, 0, 0));
SELECT ST_AsText(ST_MakeEnvelope(1, 1, 1, 1));
SELECT ST_AsText(ST_MakeEnvelope(-1.5, 2.25, 3.5, 4.75, 4326));
SELECT ST_AsText(ST_MakeEnvelope(0, 0, 10, NULL));
SELECT ST_AsText(ST_Collect('POINT(1 2)', 'POINT(3 4)'));
SELECT ST_AsText(ST_Collect('LINESTRING(0 0,1 1)', 'LINESTRING(2 2,3 3)'));
SELECT ST_AsText(ST_Collect('POLYGON((0 0,1 0,1 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 5),(5.5 5.2,5.8 5.2,5.8 5.5,5.5 5.2))'));
SELECT ST_AsText(ST_Collect('LINESTRING EMPTY', 'LINESTRING(2 2,3 3)'));
SELECT ST_AsText(ST_Collect('POLYGON((0 0,1 0,1 1,0 0))', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_TileEnvelope(0, 0, 0), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 1, 1), 6);
SELECT ST_AsText(ST_TileEnvelope(10, 544, 370), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 1, 3, 'POLYGON((0 0,100 0,100 100,0 100,0 0))'));
SELECT ST_AsText(ST_TileEnvelope(1, 0, 1, 'LINESTRING(-10 -20,30 40)'), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 1, 3, 'POLYGON((0 0,100 0,100 100,0 100,0 0))', 0.1), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 0, 0, 'POLYGON((0 0,100 0,100 100,0 100,0 0))', 0.5), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 1, 1, 'POLYGON((0 0,100 0,100 100,0 100,0 0))', -0.25), 6);
SELECT ST_AsText(ST_TileEnvelope(2, 1, NULL));
SELECT ST_AsText(ST_Hexagon(1, 0, 0), 9);
SELECT ST_AsText(ST_Hexagon(2, 1, 1), 9);
SELECT ST_AsText(ST_Hexagon(0.5, -3, 2), 9);
SELECT ST_AsText(ST_Hexagon(1, 1, -1, 'POINT(10 20)'), 9);
SELECT ST_AsText(ST_Hexagon(1, NULL, 0), 9);
SELECT ST_AsText(ST_Square(1, 0, 0));
SELECT ST_AsText(ST_Square(2, 1, -1));
SELECT ST_AsText(ST_Square(0.5, -3, 2));
SELECT ST_AsText(ST_Square(2, 1, -1, 'POINT(10 20)'));
SELECT ST_AsText(ST_Square(2, 1, -1, NULL));
SELECT ST_GeometryType('POINT(1 2)');
SELECT ST_GeometryType('MULTIPOINT((1 2),(3 4),(1 2))');
SELECT ST_GeometryType('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_GeometryType('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))');
SELECT ST_GeometryType('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_GeometryType('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))');
SELECT ST_GeometryType('POINT EMPTY');
SELECT ST_GeometryType('MULTIPOINT EMPTY');
SELECT ST_GeometryType('LINESTRING EMPTY');
SELECT ST_GeometryType('MULTILINESTRING EMPTY');
SELECT ST_GeometryType('POLYGON EMPTY');
SELECT ST_GeometryType('MULTIPOLYGON EMPTY');
SELECT ST_GeometryType(NULL);
SELECT ST_Dimension('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_Dimension('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_Dimension('POLYGON EMPTY');
SELECT ST_Dimension(NULL);
SELECT ST_CoordDim('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_CoordDim('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_CoordDim('POLYGON EMPTY');
SELECT ST_CoordDim(NULL);
SELECT ST_NPoints('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_NPoints('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_NPoints('POLYGON EMPTY');
SELECT ST_NPoints(NULL);
SELECT ST_NumGeometries('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_NumGeometries('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_NumGeometries('POLYGON EMPTY');
SELECT ST_NumGeometries(NULL);
SELECT ST_NRings('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_NRings('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_NRings('POLYGON EMPTY');
SELECT ST_NRings(NULL);
SELECT ST_IsEmpty('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_IsEmpty('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsEmpty('POLYGON EMPTY');
SELECT ST_IsEmpty(NULL);
SELECT ST_IsClosed('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_IsClosed('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsClosed('POLYGON EMPTY');
SELECT ST_IsClosed(NULL);
SELECT ST_IsCollection('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_IsCollection('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsCollection('POLYGON EMPTY');
SELECT ST_IsCollection(NULL);
SELECT ST_IsPolygonCW('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_IsPolygonCW('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsPolygonCW('POLYGON EMPTY');
SELECT ST_IsPolygonCW(NULL);
SELECT ST_IsPolygonCCW('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_IsPolygonCCW('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsPolygonCCW('POLYGON EMPTY');
SELECT ST_IsPolygonCCW(NULL);
SELECT ST_NDims('LINESTRING(0 0,1 1)');
SELECT ST_NumGeometries('MULTILINESTRING((0 0,1 1),EMPTY)');
SELECT ST_NPoints('MULTILINESTRING((0 0,1 1),EMPTY)');
SELECT ST_IsEmpty('MULTILINESTRING(EMPTY,EMPTY)');
SELECT ST_IsClosed('LINESTRING(0 0,1 1,1 0,0 0)');
SELECT ST_IsClosed('MULTILINESTRING((0 0,1 1,1 0,0 0),(5 5,6 6,5 5))');
SELECT ST_IsClosed('MULTILINESTRING((0 0,1 1,1 0,0 0),EMPTY)');
SELECT ST_IsClosed('LINESTRING EMPTY');
SELECT ST_IsPolygonCW('POLYGON((0 0,0 10,10 10,0 0),(2 4,4 8,2 8,2 4))');
SELECT ST_IsPolygonCW('POLYGON((0 0,0 10,10 10,0 0),(2 4,2 8,4 8,2 4))');
SELECT ST_IsPolygonCCW('POLYGON((0 0,10 10,0 10,0 0),(2 4,2 8,4 8,2 4))');
SELECT ST_IsPolygonCW('POLYGON((0 0,1 1,2 2,0 0))');
SELECT ST_IsPolygonCCW('POLYGON((0 0,1 1,2 2,0 0))');
SELECT ST_NumPoints('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_NumPoints('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_NumPoints('LINESTRING EMPTY');
SELECT ST_NumPoints(NULL);
SELECT ST_NumInteriorRings('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_NumInteriorRings('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_NumInteriorRings('POLYGON EMPTY');
SELECT ST_NumInteriorRings(NULL);
SELECT ST_NumInteriorRing('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2),(6 6,6 8,8 8,8 6,6 6))');
SELECT ST_NumInteriorRings('POLYGON((0 0,10 0,10 10,0 0))');
SELECT ST_AsText(ST_StartPoint('POINT(1 2)'));
SELECT ST_AsText(ST_StartPoint('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_StartPoint('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_StartPoint('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_StartPoint('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_StartPoint('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_StartPoint('POINT EMPTY'));
SELECT ST_AsText(ST_StartPoint('POLYGON EMPTY'));
SELECT ST_AsText(ST_StartPoint(NULL));
SELECT ST_AsText(ST_EndPoint('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_EndPoint('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_EndPoint('LINESTRING EMPTY'));
SELECT ST_AsText(ST_EndPoint(NULL));
SELECT ST_AsText(ST_GeometryN('POINT(1 2)', 1));
SELECT ST_AsText(ST_GeometryN('POINT(1 2)', 2));
SELECT ST_AsText(ST_GeometryN('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 1));
SELECT ST_AsText(ST_GeometryN('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 2));
SELECT ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(1 2))', 3));
SELECT ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(1 2))', 4));
SELECT ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(1 2))', 0));
SELECT ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(1 2))', -1));
SELECT ST_AsText(ST_GeometryN('MULTILINESTRING((0 0,1 1),EMPTY)', 2));
SELECT ST_AsText(ST_GeometryN('POLYGON EMPTY', 1));
SELECT ST_AsText(ST_GeometryN('MULTIPOLYGON EMPTY', 1));
SELECT ST_AsText(ST_GeometryN(NULL, 1));
SELECT ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(1 2))', NULL));
SELECT ST_X('POINT(1 2)');
SELECT ST_Y('POINT(1 2)');
SELECT ST_X('POINT(-1.5 2.25)');
SELECT ST_Y('POINT(-1.5 2.25)');
SELECT ST_X('POINT EMPTY');
SELECT ST_Y('POINT EMPTY');
SELECT ST_X(NULL);
SELECT ST_Y(NULL);
SELECT ST_XMin('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_XMin('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_XMin('POINT EMPTY');
SELECT ST_XMin(NULL);
SELECT ST_XMax('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_XMax('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_XMax('POINT EMPTY');
SELECT ST_XMax(NULL);
SELECT ST_YMin('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_YMin('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_YMin('POINT EMPTY');
SELECT ST_YMin(NULL);
SELECT ST_YMax('LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_YMax('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_YMax('POINT EMPTY');
SELECT ST_YMax(NULL);
SELECT ST_XMin('LINESTRING(-1.5 2.25,3.5 -4.75)');
SELECT ST_YMax('LINESTRING(-1.5 2.25,3.5 -4.75)');
SELECT ST_AsText(ST_Envelope('POINT(1 2)'));
SELECT ST_AsText(ST_Envelope('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Envelope('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Envelope('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_Envelope('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Envelope('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Envelope('POINT EMPTY'));
SELECT ST_AsText(ST_Envelope('POLYGON EMPTY'));
SELECT ST_AsText(ST_Envelope(NULL));
SELECT ST_AsText(ST_Envelope('LINESTRING(1 2,5 2)'));
SELECT ST_AsText(ST_Envelope('LINESTRING(1 2,1 7)'));
SELECT ST_AsText(ST_Envelope('MULTIPOINT((1 2),(1 2))'));
SELECT ST_AsText(ST_Envelope('LINESTRING(-1.5 2.25,3.5 -4.75)'));
SELECT ST_AsText(ST_BoundingDiagonal('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_BoundingDiagonal('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_BoundingDiagonal('POLYGON EMPTY'));
SELECT ST_AsText(ST_BoundingDiagonal(NULL));
SELECT ST_AsText(ST_BoundingDiagonal('LINESTRING(0 0,3 4,3 4,6 0)', true));
SELECT ST_AsText(ST_BoundingDiagonal('LINESTRING(0 0,3 4,3 4,6 0)', false));
SELECT ST_AsText(ST_BoundingDiagonal('LINESTRING(0.1 0.2,0.3 0.7)', true));
SELECT ST_AsText(ST_BoundingDiagonal('LINESTRING(0 0,3 4,3 4,6 0)', NULL));
SELECT ST_AsText(ST_Expand('LINESTRING(0 0,3 4,3 4,6 0)', 1));
SELECT ST_AsText(ST_Expand('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 1));
SELECT ST_AsText(ST_Expand('POLYGON EMPTY', 1));
SELECT ST_AsText(ST_Expand(NULL, 1));
SELECT ST_AsText(ST_Expand('POINT(1 2)', 0));
SELECT ST_AsText(ST_Expand('LINESTRING(0 0,3 4,3 4,6 0)', 0.5, 2));
SELECT ST_AsText(ST_Expand('POINT(1 2)', 0.5, 2));
SELECT ST_AsText(ST_Expand('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', -1));
SELECT ST_AsText(ST_Expand('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', -7, 1));
SELECT ST_AsText(ST_Expand('LINESTRING(0 0,3 4,3 4,6 0)', 0.5, 2, 3));
SELECT ST_AsText(ST_Expand('LINESTRING(0 0,3 4,3 4,6 0)', 0.5, 2, 3, 4));
SELECT ST_AsText(ST_Expand('POINT EMPTY', 1, 2));
SELECT ST_AsText(ST_Expand('LINESTRING(0 0,3 4,3 4,6 0)', NULL));
SELECT ST_AsText(ST_Points('POINT(1 2)'));
SELECT ST_AsText(ST_Points('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Points('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Points('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_Points('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Points('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Points('POINT EMPTY'));
SELECT ST_AsText(ST_Points('POLYGON EMPTY'));
SELECT ST_AsText(ST_Points(NULL));
SELECT ST_AsText(ST_Boundary('POINT(1 2)'));
SELECT ST_AsText(ST_Boundary('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Boundary('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Boundary('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Boundary('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Boundary('POINT EMPTY'));
SELECT ST_AsText(ST_Boundary('POLYGON EMPTY'));
SELECT ST_AsText(ST_Boundary(NULL));
SELECT ST_AsText(ST_Boundary('LINESTRING(0 0,1 1,1 0,0 0)'));
SELECT ST_AsText(ST_Boundary('POLYGON((0 0,10 0,10 10,0 0))'));
SELECT ST_AsText(ST_Boundary('MULTIPOLYGON(((0 0,10 0,10 10,0 0)))'));
SELECT ST_AsText(ST_Boundary('LINESTRING EMPTY'));
SELECT ST_AsText(ST_Boundary('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_Boundary('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_Normalize(ST_Boundary('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))')));
SELECT ST_AsText(ST_Normalize(ST_Boundary('MULTILINESTRING((0 0,1 1),(1 1,2 2),(5 5,6 6))')));
SELECT ST_AsText(ST_Normalize(ST_Boundary('MULTILINESTRING((5 5,6 6),(1 1,2 2),(0 0,1 1))')));
SELECT ST_AsText(ST_Normalize(ST_Boundary('MULTILINESTRING((0 0,1 1),(1 1,2 2),(1 1,3 3))')));
SELECT ST_Summary(NULL);
SELECT ST_OrderingEquals('LINESTRING(0 0,3 4,3 4,6 0)', 'LINESTRING(0 0,3 4,3 4,6 0)');
SELECT ST_OrderingEquals('LINESTRING(0 0,3 4,3 4,6 0)', 'LINESTRING(6 0,3 4,3 4,0 0)');
SELECT ST_OrderingEquals('LINESTRING(0 0,3 4,3 4,6 0)', 'LINESTRING(0 0,3 4,6 0)');
SELECT ST_OrderingEquals('POINT(1 2)', 'POINT(1 2)');
SELECT ST_OrderingEquals('POINT(1 2)', 'POINT(1 3)');
SELECT ST_OrderingEquals('POINT(1 2)', 'MULTIPOINT((1 2))');
SELECT ST_OrderingEquals('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_OrderingEquals('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'POLYGON((10 0,10 10,0 10,0 0,10 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_OrderingEquals('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'POLYGON((0 0,10 0,10 10,0 10,0 0))');
SELECT ST_OrderingEquals('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))');
SELECT ST_OrderingEquals('MULTIPOINT((1 2),(3 4),(1 2))', 'MULTIPOINT((3 4),(1 2),(1 2))');
SELECT ST_OrderingEquals('POINT EMPTY', 'POINT EMPTY');
SELECT ST_OrderingEquals('POINT EMPTY', 'LINESTRING EMPTY');
SELECT ST_OrderingEquals('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_OrderingEquals('MULTILINESTRING((0 0,1 1),EMPTY)', 'MULTILINESTRING((0 0,1 1))');
SELECT ST_OrderingEquals('POINT(0 0)', 'POINT(-0 0)');
SELECT ST_OrderingEquals(NULL, 'POINT(1 2)');
SELECT ST_OrderingEquals('POINT(1 2)', NULL);
SELECT ST_AsText(ST_Force2D('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Force2D('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Force2D('LINESTRING EMPTY'));
SELECT ST_AsText(ST_Force2D(NULL));
SELECT ST_AsText(ST_Force2D('POINT Z (1 2 3)'));
SELECT ST_AsText(ST_Force2D('LINESTRING ZM (1 2 3 4,5 6 7 8)'));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4,3 4,6 0)', 'POINT(1 2)'));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4,3 4,6 0)', 'POINT(1 2)', 0));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4,3 4,6 0)', 'POINT(1 2)', 2));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4,3 4,6 0)', 'POINT(1 2)', 4));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4,3 4,6 0)', 'POINT(1 2)', -1));
SELECT ST_AsText(ST_AddPoint('LINESTRING EMPTY', 'POINT(1 2)'));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT EMPTY'));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT EMPTY', 7));
SELECT ST_AsText(ST_AddPoint(NULL, 'POINT(1 2)'));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4)', NULL));
SELECT ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', NULL));
SELECT ST_AsText(ST_RemovePoint('LINESTRING(0 0,3 4,3 4,6 0)', 0));
SELECT ST_AsText(ST_RemovePoint('LINESTRING(0 0,3 4,3 4,6 0)', 1));
SELECT ST_AsText(ST_RemovePoint('LINESTRING(0 0,3 4,3 4,6 0)', 3));
SELECT ST_AsText(ST_RemovePoint(NULL, 0));
SELECT ST_AsText(ST_RemovePoint('LINESTRING(0 0,3 4,3 4,6 0)', NULL));
SELECT ST_AsText(ST_SetPoint('LINESTRING(0 0,3 4,3 4,6 0)', 0, 'POINT(1 2)'));
SELECT ST_AsText(ST_SetPoint('LINESTRING(0 0,3 4,3 4,6 0)', 3, 'POINT(1 2)'));
SELECT ST_AsText(ST_SetPoint('LINESTRING(0 0,3 4,3 4,6 0)', -1, 'POINT(1 2)'));
SELECT ST_AsText(ST_SetPoint('LINESTRING(0 0,3 4,3 4,6 0)', -4, 'POINT(1 2)'));
SELECT ST_AsText(ST_SetPoint(NULL, 0, 'POINT(1 2)'));
SELECT ST_AsText(ST_SetPoint('LINESTRING(0 0,3 4,3 4,6 0)', 0, NULL));
SELECT ST_AsText(ST_Reverse('POINT(1 2)'));
SELECT ST_AsText(ST_Reverse('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Reverse('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Reverse('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_Reverse('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Reverse('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Reverse('POINT EMPTY'));
SELECT ST_AsText(ST_Reverse('POLYGON EMPTY'));
SELECT ST_AsText(ST_Reverse(NULL));
SELECT ST_AsText(ST_ForcePolygonCW('POINT(1 2)'));
SELECT ST_AsText(ST_ForcePolygonCW('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_ForcePolygonCW('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_ForcePolygonCW('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_ForcePolygonCW('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_ForcePolygonCW('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_ForcePolygonCW('POINT EMPTY'));
SELECT ST_AsText(ST_ForcePolygonCW('POLYGON EMPTY'));
SELECT ST_AsText(ST_ForcePolygonCW(NULL));
SELECT ST_AsText(ST_ForcePolygonCCW('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_ForcePolygonCCW('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_ForcePolygonCCW('POLYGON EMPTY'));
SELECT ST_AsText(ST_ForcePolygonCCW(NULL));
SELECT ST_AsText(ST_ForceRHR('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_ForceRHR('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_ForceRHR('POLYGON EMPTY'));
SELECT ST_AsText(ST_ForceRHR(NULL));
SELECT ST_AsText(ST_ForcePolygonCW('POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,4 2,4 4,2 4,2 2))'));
SELECT ST_AsText(ST_ForcePolygonCCW('POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,4 2,4 4,2 4,2 2))'));
SELECT ST_AsText(ST_ForcePolygonCW('POLYGON((0 0,1 1,2 2,0 0))'));
SELECT ST_AsText(ST_ForcePolygonCCW('POLYGON((0 0,1 1,2 2,0 0))'));
SELECT ST_AsText(ST_Multi('POINT(1 2)'));
SELECT ST_AsText(ST_Multi('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Multi('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Multi('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_Multi('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Multi('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Multi('POINT EMPTY'));
SELECT ST_AsText(ST_Multi('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_Multi('LINESTRING EMPTY'));
SELECT ST_AsText(ST_Multi('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_Multi('POLYGON EMPTY'));
SELECT ST_AsText(ST_Multi('MULTIPOLYGON EMPTY'));
SELECT ST_AsText(ST_Multi(NULL));
SELECT ST_AsText(ST_CollectionExtract('POINT(1 2)'));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_CollectionExtract('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_CollectionExtract('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_CollectionExtract('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_CollectionExtract('POINT EMPTY'));
SELECT ST_AsText(ST_CollectionExtract('POLYGON EMPTY'));
SELECT ST_AsText(ST_CollectionExtract(NULL));
SELECT ST_AsText(ST_CollectionExtract('MULTILINESTRING((0 0,1 1),EMPTY,(2 2,3 3))'));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOLYGON(EMPTY,((0 0,1 0,1 1,0 0)))'));
SELECT ST_AsText(ST_CollectionExtract('POINT(1 2)', 1));
SELECT ST_AsText(ST_CollectionExtract('POINT(1 2)', 2));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))', 3));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))', 1));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOINT((1 2),(3 4),(1 2))', 0));
SELECT ST_AsText(ST_CollectionExtract('MULTILINESTRING((0 0,1 1),EMPTY,(2 2,3 3))', 2));
SELECT ST_AsText(ST_CollectionExtract('POINT EMPTY', 1));
SELECT ST_AsText(ST_CollectionExtract('POINT EMPTY', 3));
SELECT ST_AsText(ST_CollectionExtract(NULL, 1));
SELECT ST_AsText(ST_CollectionExtract('POINT(1 2)', NULL));
SELECT ST_AsText(ST_CollectionHomogenize('POINT(1 2)'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_CollectionHomogenize('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_CollectionHomogenize('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_CollectionHomogenize('POINT EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize('LINESTRING EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize('POLYGON EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOLYGON EMPTY'));
SELECT ST_AsText(ST_CollectionHomogenize(NULL));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOINT((1 2))'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTILINESTRING((0 0,1 1))'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))'));
SELECT ST_AsText(ST_CollectionHomogenize('MULTILINESTRING((0 0,1 1),EMPTY)'));
SELECT ST_AsText(ST_Normalize('POINT(1 2)'));
SELECT ST_AsText(ST_Normalize('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_Normalize('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_Normalize('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_Normalize('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_Normalize('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_Normalize('POINT EMPTY'));
SELECT ST_AsText(ST_Normalize('POLYGON EMPTY'));
SELECT ST_AsText(ST_Normalize(NULL));
SELECT ST_AsText(ST_Normalize('LINESTRING(2 0,1 1,0 0)'));
SELECT ST_AsText(ST_Normalize('LINESTRING(1 1,0 0,1 0,1 1)'));
SELECT ST_AsText(ST_Normalize('POLYGON((10 10,0 0,10 0,10 10),(2 1,8 7,8 1,2 1))'));
SELECT ST_AsText(ST_Normalize('MULTIPOINT((1 2),(3 4),(0 5))'));
SELECT ST_AsText(ST_Normalize('MULTILINESTRING((0 0,1 1),(5 5,2 2,3 3))'));
SELECT ST_AsText(ST_Normalize('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,9 5,9 9,5 5)))'));
SELECT ST_AsText(ST_Normalize('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,1 2,2 2,2 1,1 1),(5 5,5 7,7 7,7 5,5 5))'));
SELECT ST_AsText(ST_Normalize('MULTILINESTRING(EMPTY,(0 0,1 1))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POINT(1 2)'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTIPOINT((1 2),(3 4),(1 2))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,3 4,3 4,6 0)'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POINT EMPTY'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POLYGON EMPTY'));
SELECT ST_AsText(ST_RemoveRepeatedPoints(NULL));
SELECT ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,0.5 0,1 0,5 0,5.5 0,10 0)', 1));
SELECT ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,0.5 0,1 0,5 0,5.5 0,10 0)', 0));
SELECT ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,0 0,0 0)'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POLYGON((0 0,10 0,10 0,10 10,0 0))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('POLYGON((0 0,10 0,10 10,10 10.5,0 0))', 1));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTIPOINT((3 3),(1 1),(3 3),(2 2))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTIPOINT((3 3),(1 1),(2 2))'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTIPOINT((0 0),(0.5 0),(3 3))', 1));
SELECT ST_AsText(ST_RemoveRepeatedPoints('MULTILINESTRING((0 0,1 1,1 1),EMPTY)'));
SELECT ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,3 4,3 4,6 0)', NULL));
SELECT ST_AsText(ST_Segmentize('POINT(1 2)', 4), 9);
SELECT ST_AsText(ST_Segmentize('MULTIPOINT((1 2),(3 4),(1 2))', 4), 9);
SELECT ST_AsText(ST_Segmentize('LINESTRING(0 0,3 4,3 4,6 0)', 4), 9);
SELECT ST_AsText(ST_Segmentize('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 4), 9);
SELECT ST_AsText(ST_Segmentize('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 4), 9);
SELECT ST_AsText(ST_Segmentize('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 4), 9);
SELECT ST_AsText(ST_Segmentize('POINT EMPTY', 4), 9);
SELECT ST_AsText(ST_Segmentize('POLYGON EMPTY', 4), 9);
SELECT ST_AsText(ST_Segmentize(NULL, 4), 9);
SELECT ST_AsText(ST_Segmentize('LINESTRING(0 0,12 0)', 5));
SELECT ST_AsText(ST_Segmentize('POLYGON((0 0,8 0,8 6,0 0))', 5));
SELECT ST_AsText(ST_Segmentize('LINESTRING(0 0,12 0)', 100));
SELECT ST_AsText(ST_Segmentize('LINESTRING(0 0,0 0,3 0,3 0)', 2));
SELECT ST_AsText(ST_Segmentize('POINT(1 2)', 0));
SELECT ST_AsText(ST_Segmentize('MULTIPOINT((1 2),(3 4))', -1));
SELECT ST_AsText(ST_Segmentize('LINESTRING(0 0,12 0)', NULL));
SELECT ST_AsText(ST_SnapToGrid('POINT(1 2)', 4));
SELECT ST_AsText(ST_SnapToGrid('MULTIPOINT((1 2),(3 4),(1 2))', 4));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(0 0,3 4,3 4,6 0)', 4));
SELECT ST_AsText(ST_SnapToGrid('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 4));
SELECT ST_AsText(ST_SnapToGrid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 4));
SELECT ST_AsText(ST_SnapToGrid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 4));
SELECT ST_AsText(ST_SnapToGrid('POINT EMPTY', 4));
SELECT ST_AsText(ST_SnapToGrid('POLYGON EMPTY', 4));
SELECT ST_AsText(ST_SnapToGrid(NULL, 4));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 1));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 2, 0.5));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 0.5, 0.5, 2, 2));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(1.1 2.6,3.4 4.5,5.5 6.49)', 'POINT(0.5 0.5)', 2, 2, 7, 8));
SELECT ST_AsText(ST_SnapToGrid('POINT(1.2345678 2.3456789)', 0.001));
SELECT ST_AsText(ST_SnapToGrid('POINT(1.2345678 2.3456789)', 0.01, 0));
SELECT ST_AsText(ST_SnapToGrid('POINT(1.2345678 2.3456789)', 0));
SELECT ST_AsText(ST_SnapToGrid('POINT(1.2345678 2.3456789)', -1));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(1.1 2.2,1.3 2.4)', 1));
SELECT ST_AsText(ST_SnapToGrid('POLYGON((0 0,10 0,10 10,0 0),(1 1,1.2 1,1.2 1.2,1 1))', 1));
SELECT ST_AsText(ST_SnapToGrid('POLYGON((1 1,1.2 1,1.2 1.2,1 1))', 1));
SELECT ST_AsText(ST_SnapToGrid('MULTILINESTRING((1.1 2.2,1.3 2.4),(0 0,5 5))', 1));
SELECT ST_AsText(ST_SnapToGrid('MULTIPOINT((1.1 1.1),(1.2 1.2))', 1));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING EMPTY', 'LINESTRING(0 0,1 1)', 1, 1, 1, 1));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(0 0,3 4)', NULL));
SELECT ST_AsText(ST_SnapToGrid('LINESTRING(0 0,3 4)', NULL, 1, 1, 1, 1));
SELECT ST_AsText(ST_SwapOrdinates('LINESTRING(0 0,3 4,3 4,6 0)', 'xy'));
SELECT ST_AsText(ST_SwapOrdinates('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'xy'));
SELECT ST_AsText(ST_SwapOrdinates('POLYGON EMPTY', 'xy'));
SELECT ST_AsText(ST_SwapOrdinates(NULL, 'xy'));
SELECT ST_AsText(ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'yx'));
SELECT ST_AsText(ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'XY'));
SELECT ST_AsText(ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'xx'));
SELECT ST_AsText(ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'yy'));
SELECT ST_AsText(ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT(10 10)'));
SELECT ST_AsText(ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT(0 0)'));
SELECT ST_AsText(ST_Scroll('LINESTRING(0 0,10 0,10 10,10 0,5 5,0 0)', 'POINT(10 0)'));
SELECT ST_AsText(ST_Scroll(NULL, 'POINT(10 10)'));
SELECT ST_AsText(ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', NULL));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 2));
SELECT ST_AsText(ST_QuantizeCoordinates('LINESTRING(1.23456789 9.87654321,123.456789 987.654321)', 3));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 0, 4));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 2, 4, 5));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 2, 4, 5, 6));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 6));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', 20));
SELECT ST_AsText(ST_QuantizeCoordinates('POINT EMPTY', 2));
SELECT ST_AsText(ST_QuantizeCoordinates('POLYGON EMPTY', 2));
SELECT ST_AsText(ST_QuantizeCoordinates(NULL, 2));
SELECT ST_AsText(ST_ShiftLongitude('POINT(-170 10)'));
SELECT ST_AsText(ST_ShiftLongitude('LINESTRING(-170 10,170 20)'));
SELECT ST_AsText(ST_ShiftLongitude('POLYGON EMPTY'));
SELECT ST_AsText(ST_ShiftLongitude(NULL));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', 5));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', 5, 10));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', 0, 5));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', 0));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4,3 4,6 0)', 2.5, 2.5), 9);
SELECT ST_AsText(ST_LineExtend('LINESTRING(1 1,1 1,4 5,4 5)', 5, 5));
SELECT ST_AsText(ST_LineExtend('LINESTRING(1 1,1 1)', 5, 5));
SELECT ST_AsText(ST_LineExtend('LINESTRING EMPTY', 5));
SELECT ST_AsText(ST_LineExtend(NULL, 5));
SELECT ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', NULL));
SELECT ST_AsText(ST_RemoveSmallParts('POINT(1 2)', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOINT((1 2),(3 4),(1 2))', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('LINESTRING(0 0,3 4,3 4,6 0)', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('POINT EMPTY', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('POLYGON EMPTY', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts(NULL, 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 50, 0));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 0, 50));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 0, 0));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', -1, -1));
SELECT ST_AsText(ST_RemoveSmallParts('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 11, 11));
SELECT ST_AsText(ST_RemoveSmallParts('MULTILINESTRING((0 0,1 1),(0 0,10 10),EMPTY)', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('LINESTRING(0 0,1 1)', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('LINESTRING(0 0,10 1)', 5, 5));
SELECT ST_AsText(ST_RemoveSmallParts('POLYGON((0 0,10 0,10 10,0 0))', NULL, 5));
SELECT ST_AsText(ST_Affine('POINT(1 2)', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('MULTIPOINT((1 2),(3 4),(1 2))', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('LINESTRING(0 0,3 4,3 4,6 0)', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('POINT EMPTY', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('POLYGON EMPTY', 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine(NULL, 2, 0.5, -0.5, 3, 10, 20));
SELECT ST_AsText(ST_Affine('LINESTRING(1 2,3 4)', 0, -1, 1, 0, 0, 0));
SELECT ST_AsText(ST_Affine('LINESTRING(1 2,3 4)', 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7));
SELECT ST_AsText(ST_Affine('LINESTRING(1 2,3 4)', 2, 0.5, -0.5, 3, 10, NULL));
SELECT ST_AsText(ST_Rotate('LINESTRING(0 0,3 4,3 4,6 0)', pi() / 6), 9);
SELECT ST_AsText(ST_Rotate('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', pi() / 6), 9);
SELECT ST_AsText(ST_Rotate('POLYGON EMPTY', pi() / 6), 9);
SELECT ST_AsText(ST_Rotate(NULL, pi() / 6), 9);
SELECT ST_AsText(ST_RotateZ('LINESTRING(1 1,2 3)', pi() / 2), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', pi() / 2), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', -pi() / 3, 5, 7), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', pi() / 4, 'POINT(5 7)'), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', 1, 'POINT EMPTY'), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', 1, NULL), 9);
SELECT ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', NULL), 9);
SELECT ST_AsText(ST_Scale('LINESTRING(0 0,3 4,3 4,6 0)', 2, 0.5));
SELECT ST_AsText(ST_Scale('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 2, 0.5));
SELECT ST_AsText(ST_Scale('POLYGON EMPTY', 2, 0.5));
SELECT ST_AsText(ST_Scale(NULL, 2, 0.5));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', 2, 0.5, 7));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', -1, 1));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', 'POINT(2 2)', 'LINESTRING(0 0,1 1)'));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', 'POINT(2 2)', 'POINT EMPTY'));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', NULL));
SELECT ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', 2, NULL));
SELECT ST_AsText(ST_Translate('POINT(1 2)', 10, -1.5));
SELECT ST_AsText(ST_Translate('MULTIPOINT((1 2),(3 4),(1 2))', 10, -1.5));
SELECT ST_AsText(ST_Translate('LINESTRING(0 0,3 4,3 4,6 0)', 10, -1.5));
SELECT ST_AsText(ST_Translate('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 10, -1.5));
SELECT ST_AsText(ST_Translate('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 10, -1.5));
SELECT ST_AsText(ST_Translate('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 10, -1.5));
SELECT ST_AsText(ST_Translate('POINT EMPTY', 10, -1.5));
SELECT ST_AsText(ST_Translate('POLYGON EMPTY', 10, -1.5));
SELECT ST_AsText(ST_Translate(NULL, 10, -1.5));
SELECT ST_AsText(ST_Translate('LINESTRING(1 2,3 4)', 10, -1.5, 5));
SELECT ST_AsText(ST_Translate('LINESTRING(1 2,3 4)', NULL, 1));
SELECT ST_AsText(ST_TransScale('LINESTRING(0 0,3 4,3 4,6 0)', 1, -1, 2, 0.5));
SELECT ST_AsText(ST_TransScale('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 1, -1, 2, 0.5));
SELECT ST_AsText(ST_TransScale('POLYGON EMPTY', 1, -1, 2, 0.5));
SELECT ST_AsText(ST_TransScale(NULL, 1, -1, 2, 0.5));
SELECT ST_AsText(ST_TransScale('LINESTRING(1 2,3 4)', 1, 1, 2, NULL));
SELECT st_astext(st_reverse('LINESTRING(0 0,1 1)'));
SELECT ST_NPOINTS('LINESTRING(0 0,1 1)');

-- The queries whose syntax differs in PostGIS (arrays, sets instead of arrays, named arguments, columns instead of constants):
-- the reference is the result of the equivalent query in PostGIS 3.7.
SELECT ST_AsText(ST_MakePoint(materialize(1), materialize(2.5)));
SELECT arrayMap(x -> ST_AsText(ST_MakePoint(x, x * 2)), [1, 2, 3]);
SELECT ST_AsText(ST_MakeLine(['POINT(1 2)', 'POINT(3 4)', 'POINT(5 6)']));
SELECT ST_AsText(ST_MakeLine(['POINT(1 2)']));
SELECT ST_AsText(ST_MakeLine(['MULTIPOINT((1 2),(3 4))', 'LINESTRING(3 4,5 6)', 'POLYGON((0 0,1 0,1 1,0 0))', 'MULTILINESTRING((5 6,7 8),(9 9,0 0))', 'POINT(0 0)']));
SELECT ST_AsText(ST_MakeLine([NULL, 'POINT(1 2)', NULL, 'POINT(3 4)']));
SELECT ST_AsText(ST_MakeLine(['POINT EMPTY', 'LINESTRING EMPTY']));
SELECT ST_AsText(ST_MakeLine(materialize('POINT(1 2)'), materialize('POINT(3 4)')));
SELECT ST_AsText(ST_MakeLine(materialize(['POINT(1 2)', 'POINT(3 4)'])));
SELECT arrayMap(x -> ST_AsText(ST_MakeLine(ST_MakePoint(x, 0), ST_MakePoint(0, x))), [1, 2, 3]);
SELECT ST_AsText(ST_LineFromMultiPoint(materialize('MULTIPOINT((1 2),(3 4),(5 6))')));
SELECT ST_AsText(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', ['LINESTRING(2 1,8 1,8 7,2 1)']));
SELECT ST_AsText(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 10,0 0)', ['LINESTRING(1 1,2 1,2 2,1 1)', 'LINESTRING(5 5,6 5,6 6,5 5)']));
SELECT ST_AsText(ST_MakePolygon(materialize('LINESTRING(0 0,10 0,10 10,0 0)')));
SELECT ST_AsText(ST_MakePolygon(materialize('LINESTRING(0 0,10 0,10 10,0 0)'), materialize(['LINESTRING(2 1,8 1,8 7,2 1)'])));
SELECT ST_AsText(ST_MakeEnvelope(materialize(0), 0, 10, 5));
SELECT ST_AsText(ST_MakeBox2D('POINT(0 0)', 'POINT(10 5)'));
SELECT ST_AsText(ST_MakeBox2D('POINT(10 5)', 'POINT(0 0)'));
SELECT ST_AsText(ST_MakeBox2D('POINT(1 2)', 'POINT(1 2)'));
SELECT ST_AsText(ST_MakeBox2D('POINT(1 2)', 'POINT(5 2)'));
SELECT ST_AsText(ST_MakeBox2D('POINT(1 7)', 'POINT(1 2)'));
SELECT ST_AsText(ST_MakeBox2D(NULL, 'POINT(1 2)'));
SELECT ST_AsText(ST_MakeBox2D(materialize('POINT(0 0)'), materialize('POINT(10 5)')));
SELECT ST_AsText(ST_Collect(['POINT(1 2)', 'POINT(3 4)', 'POINT(5 6)']));
SELECT ST_AsText(ST_Collect(['POINT(1 2)']));
SELECT ST_AsText(ST_Collect(['LINESTRING(0 0,1 1)', 'LINESTRING(2 2,3 3)']));
SELECT ST_AsText(ST_Collect(['POLYGON((0 0,1 0,1 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 5))']));
SELECT ST_AsText(ST_Collect([NULL, 'POINT(1 2)', 'POINT(3 4)']));
SELECT ST_AsText(ST_Collect(materialize('POINT(1 2)'), materialize('POINT(3 4)')));
SELECT ST_AsText(ST_Collect(materialize(['POINT(1 2)', 'POINT(3 4)'])));
SELECT ST_AsText(ST_TileEnvelope(1, 0, 0, 0.1), 6);
SELECT ST_AsText(ST_TileEnvelope(3, 2, 5, 0.25), 6);
SELECT ST_AsText(ST_TileEnvelope(materialize(2), materialize(1), materialize(1)), 6);
SELECT arrayMap(x -> ST_AsText(ST_TileEnvelope(2, x, 3 - x, 'POLYGON((0 0,100 0,100 100,0 100,0 0))')), [0, 1, 2, 3]);
SELECT ST_AsText(ST_Hexagon(materialize(1), materialize(2), materialize(3)), 9);
SELECT ST_AsText(ST_Square(materialize(2), materialize(1), materialize(-1), materialize('POINT(10 20)')));
SELECT arrayMap(x -> ST_AsText(ST_Square(2, x, -x)), [0, 1, 2]);
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SquareGrid(5, 'POLYGON((1 1,9 1,9 9,1 1))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SquareGrid(2.5, 'LINESTRING(-1 -1,3 1)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SquareGrid(10, 'POINT(5 5)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SquareGrid(1, 'POLYGON EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g, 9), ST_HexagonGrid(5, 'POLYGON((1 1,9 1,9 9,1 1))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g, 9), ST_HexagonGrid(10, 'POINT(5 5)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g, 9), ST_HexagonGrid(1, 'POINT EMPTY')), ';'), ']');
SELECT length(ST_SquareGrid(1, 'LINESTRING(0.5 0.5,20.5 10.5)'));
SELECT length(ST_HexagonGrid(1, 'LINESTRING(0.5 0.5,20.5 10.5)'));
SELECT length(ST_SquareGrid(0, 'LINESTRING(0.5 0.5,20.5 10.5)'));
SELECT length(ST_SquareGrid(1, NULL));
SELECT arrayMap(x -> length(ST_SquareGrid(x, 'LINESTRING(0.5 0.5,20.5 10.5)')), [1, 2, 5]);
SELECT arrayMap(g -> ST_GeometryType(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_Dimension(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_CoordDim(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NPoints(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NumGeometries(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NRings(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_IsEmpty(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_IsClosed(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_IsCollection(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_IsPolygonCW(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_IsPolygonCCW(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NumPoints(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NumInteriorRings(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_StartPoint(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_EndPoint(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_GeometryN(g, 2)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_GeometryN('MULTIPOINT((1 2),(3 4),(5 6))', x)), [0, 1, 2, 3, 4]);
SELECT arrayMap(g -> ST_AsText(ST_GeometryN(g, 1)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_X(g), ['POINT(1 2)', 'POINT(-1.5 2.25)', 'POINT EMPTY']);
SELECT arrayMap(g -> ST_Y(g), ['POINT(1 2)', 'POINT(-1.5 2.25)', 'POINT EMPTY']);
SELECT arrayMap(g -> ST_XMin(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_XMax(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_YMin(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_YMax(g), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Envelope(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_BoundingDiagonal(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Expand(g, 1)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_Expand('POINT(1 2)', x, x * 2)), [0, 1, 2.5]);
SELECT arrayMap(g -> ST_AsText(ST_Points(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Boundary(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT replaceAll(ST_Summary('POINT(1 2)'), '\n', '|');
SELECT replaceAll(ST_Summary('MULTIPOINT((1 2),(3 4),(1 2))'), '\n', '|');
SELECT replaceAll(ST_Summary('LINESTRING(0 0,3 4,3 4,6 0)'), '\n', '|');
SELECT replaceAll(ST_Summary('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'), '\n', '|');
SELECT replaceAll(ST_Summary('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'), '\n', '|');
SELECT replaceAll(ST_Summary('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))'), '\n', '|');
SELECT replaceAll(ST_Summary('POINT EMPTY'), '\n', '|');
SELECT replaceAll(ST_Summary('POLYGON EMPTY'), '\n', '|');
SELECT ST_Summary(materialize('POINT(1 2)'));
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('POINT(1 2)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('MULTIPOINT((1 2),(3 4),(1 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('LINESTRING(0 0,3 4,3 4,6 0)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('POINT EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('MULTIPOLYGON EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump('MULTILINESTRING((0 0,1 1),EMPTY)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump(NULL)), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Dump(materialize('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'))), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('POINT(1 2)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('MULTIPOINT((1 2),(3 4),(1 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('LINESTRING(0 0,3 4,3 4,6 0)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('POINT EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints('POLYGON EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints(NULL)), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpPoints(materialize('LINESTRING(0 0,3 4,3 4,6 0)'))), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpRings('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpRings('POLYGON((0 0,10 0,10 10,0 10,0 0))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpRings('POLYGON EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpRings(NULL)), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpRings(materialize('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'))), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('POINT(1 2)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('MULTIPOINT((1 2),(3 4),(1 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('LINESTRING(0 0,3 4,3 4,6 0)')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('LINESTRING EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments('POLYGON EMPTY')), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments(NULL)), ';'), ']');
SELECT concat('[', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_DumpSegments(materialize('MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))'))), ';'), ']');
SELECT arrayMap(g -> length(ST_Dump(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> length(ST_DumpPoints(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> length(ST_DumpSegments(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT ST_OrderingEquals(materialize('LINESTRING(0 0,1 1)'), materialize('LINESTRING(0 0,1 1)'));
SELECT arrayMap(g -> ST_OrderingEquals(g, 'LINESTRING(0 0,3 4,3 4,6 0)'), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_Force2D(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT ST_AsText(ST_AddPoint(materialize('LINESTRING(0 0,3 4)'), materialize('POINT(1 2)'), materialize(1)));
SELECT arrayMap(x -> ST_AsText(ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', x)), [-1, 0, 1, 2]);
SELECT ST_AsText(ST_RemovePoint(materialize('LINESTRING(0 0,3 4,3 4,6 0)'), materialize(1)));
SELECT ST_AsText(ST_SetPoint(materialize('LINESTRING(0 0,3 4,3 4,6 0)'), materialize(1), materialize('POINT(1 2)')));
SELECT arrayMap(g -> ST_AsText(ST_Reverse(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_ForcePolygonCW(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_ForcePolygonCCW(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_ForceRHR(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Multi(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_CollectionExtract(g, 1)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_CollectionExtract(g, 2)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_CollectionExtract(g, 3)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_CollectionExtract(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_CollectionHomogenize(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'MULTIPOINT((1 2))']);
SELECT arrayMap(g -> ST_AsText(ST_Normalize(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_RemoveRepeatedPoints(g, 5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_RemoveRepeatedPoints(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_RemoveRepeatedPoints('LINESTRING(0 0,0.5 0,1 0,5 0,5.5 0,10 0)', x)), [0, 0.5, 1, 100]);
SELECT arrayMap(g -> ST_AsText(ST_Segmentize(g, 4), 9), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_Segmentize('LINESTRING(0 0,12 0)', x)), [3, 5, 6, 20]);
SELECT arrayMap(g -> ST_AsText(ST_SnapToGrid(g, 3, 5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_SnapToGrid(g, 1, 1, 4, 4)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_SnapToGrid(g, 'POINT(1 1)', 4, 4, 0, 0)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_SnapToGrid(g, 4)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_SnapToGrid('POINT(1.2345678 2.3456789)', x)), [0.001, 0.1, 0.5, 2]);
SELECT arrayMap(g -> ST_AsText(ST_SwapOrdinates(g, 'xy')), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT ST_AsText(ST_SwapOrdinates(materialize('LINESTRING(1 2,3 4)'), materialize('xy')));
SELECT ST_AsText(ST_Scroll(materialize('LINESTRING(0 0,10 0,10 10,0 0)'), materialize('POINT(10 10)')));
SELECT arrayMap(g -> ST_AsText(ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', g)), ['POINT(0 0)', 'POINT(10 0)', 'POINT(10 10)']);
SELECT arrayMap(g -> ST_AsText(ST_QuantizeCoordinates(g, 0)), ['POINT(100.123456 0.123456)', 'MULTIPOINT((1.23456789 9.87654321),(-123.456789 987.654321))', 'LINESTRING(1.23456789 9.87654321,123.456789 987.654321)', 'MULTILINESTRING((0.001 0.002,1000.5 2000.25),(1.1 2.2,3.3 4.4))', 'POLYGON((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1))', 'MULTIPOLYGON(((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1)),((-20.5 -20.25,-30.125 -20.3,-30.7 -30.9,-20.5 -20.25)))']);
SELECT arrayMap(g -> ST_AsText(ST_QuantizeCoordinates(g, 2)), ['POINT(100.123456 0.123456)', 'MULTIPOINT((1.23456789 9.87654321),(-123.456789 987.654321))', 'LINESTRING(1.23456789 9.87654321,123.456789 987.654321)', 'MULTILINESTRING((0.001 0.002,1000.5 2000.25),(1.1 2.2,3.3 4.4))', 'POLYGON((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1))', 'MULTIPOLYGON(((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1)),((-20.5 -20.25,-30.125 -20.3,-30.7 -30.9,-20.5 -20.25)))']);
SELECT arrayMap(g -> ST_AsText(ST_QuantizeCoordinates(g, -1)), ['POINT(100.123456 0.123456)', 'MULTIPOINT((1.23456789 9.87654321),(-123.456789 987.654321))', 'LINESTRING(1.23456789 9.87654321,123.456789 987.654321)', 'MULTILINESTRING((0.001 0.002,1000.5 2000.25),(1.1 2.2,3.3 4.4))', 'POLYGON((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1))', 'MULTIPOLYGON(((0.1 0.1,10.7 0.3,10.9 10.2,0.1 0.1)),((-20.5 -20.25,-30.125 -20.3,-30.7 -30.9,-20.5 -20.25)))']);
SELECT arrayMap(x -> ST_AsText(ST_QuantizeCoordinates('POINT(100.123456 0.123456)', x)), [-2, 0, 1, 3, 8]);
SELECT arrayMap(g -> ST_AsText(ST_ShiftLongitude(g)), ['POINT(-170 10)', 'POINT(270 0)', 'MULTIPOINT((-170 10),(170 20),(190 0),(180 5),(0 0))', 'LINESTRING(-170 10,170 20)', 'MULTILINESTRING((-170 10,170 20),(200 0,360 5))', 'POLYGON((-10 0,10 0,10 10,-10 0))', 'MULTIPOLYGON(((-10 0,10 0,10 10,-10 0)),((190 0,200 0,200 10,190 0)))']);
SELECT ST_AsText(ST_LineExtend(materialize('LINESTRING(0 0,3 4)'), materialize(5), materialize(10)));
SELECT arrayMap(x -> ST_AsText(ST_LineExtend('LINESTRING(0 0,3 4)', x, x * 2)), [0, 5, 10]);
SELECT arrayMap(g -> ST_AsText(ST_RemoveSmallParts(g, 5, 5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Affine(g, 2, 0.5, -0.5, 3, 10, 20)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_Affine('LINESTRING(1 2,3 4)', x, 0, 0, x, x, -x)), [0, 1, 2.5]);
SELECT arrayMap(g -> ST_AsText(ST_Rotate(g, pi() / 6, 5, 7), 9), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Rotate(g, pi() / 6, 'POINT(5 7)'), 9), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Rotate(g, pi() / 6), 9), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_Rotate('LINESTRING(1 1,2 3)', x, 2, 1), 9), [0.5, 1, 2]);
SELECT arrayMap(g -> ST_AsText(ST_Scale(g, 'POINT(2 0.5)')), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Scale(g, 'POINT(2 0.5)', 'POINT(1 2)')), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Scale(g, 2, 0.5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Scale('LINESTRING(1 2,3 4)', g)), ['POINT(2 0.5)', 'POINT(1 1)', 'POINT(-1 0)']);
SELECT arrayMap(g -> ST_AsText(ST_Translate(g, 10, -1.5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(x -> ST_AsText(ST_Translate('LINESTRING(1 2,3 4)', x, -x)), [0, 1, 2.5]);
SELECT arrayMap(g -> ST_AsText(ST_TransScale(g, 1, -1, 2, 0.5)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Reverse(ST_GeometryN(g, 2))), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_NPoints(ST_Multi(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_Translate(ST_Envelope(g), 1, 1)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_GeometryType(ST_CollectionHomogenize(g)), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'MULTILINESTRING((0 0,3 4),(5 5,6 6,7 5,5 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))']);
SELECT arrayMap(g -> ST_AsText(ST_Points(ST_Boundary(g))), ['POINT(1 2)', 'MULTIPOINT((1 2),(3 4),(1 2))', 'LINESTRING(0 0,3 4,3 4,6 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2)),((20 20,30 20,30 30,20 20)))', 'POLYGON EMPTY']);
SELECT arrayMap(g -> ST_AsText(ST_MakeLine(ST_StartPoint(g), ST_EndPoint(g))), ['LINESTRING(0 0,3 4,3 4,6 0)', 'LINESTRING(1 1,2 2,3 5)', 'POINT(1 2)', 'LINESTRING EMPTY']);

-- The geometry data types, as constants and as the columns of a table with a row of geometries and a row of empty ones.
-- The reference is the data type of the result, and the result of PostGIS 3.7 for the same geometry given as a string;
-- where PostGIS has no result, a column of a geometry data type has an empty geometry, and a number is NaN or zero.
DROP TABLE IF EXISTS geometries;
CREATE TABLE geometries (id UInt8, point Point, multipoint MultiPoint, line LineString, multiline MultiLineString, ring Ring, polygon Polygon, multipolygon MultiPolygon) ENGINE = Memory;
INSERT INTO geometries VALUES (1, (1, 2), [(1, 2), (3, 4), (1, 2)], [(0, 0), (3, 4), (3, 4), (6, 0)], [[(0, 0), (3, 4)], [(5, 5), (6, 6), (7, 5), (5, 5)]], [(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (2, 4), (4, 4), (4, 2), (2, 2)]], [[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (2, 4), (4, 4), (4, 2), (2, 2)]], [[(20, 20), (30, 20), (30, 30), (20, 20)]]]), (2, (nan, nan), [], [], [], [], [], []);
SELECT toTypeName(ST_MakeLine(CAST((1, 2) AS Point), CAST((3, 4) AS Point))), ST_AsText(ST_MakeLine(CAST((1, 2) AS Point), CAST((3, 4) AS Point)));
SELECT toTypeName(ST_MakeLine(CAST([(0, 0), (1, 1)] AS LineString), CAST((3, 4) AS Point))), ST_AsText(ST_MakeLine(CAST([(0, 0), (1, 1)] AS LineString), CAST((3, 4) AS Point)));
SELECT toTypeName(ST_MakeLine([CAST((1, 2) AS Point), CAST((3, 4) AS Point), CAST((5, 6) AS Point)])), ST_AsText(ST_MakeLine([CAST((1, 2) AS Point), CAST((3, 4) AS Point), CAST((5, 6) AS Point)]));
SELECT toTypeName(ST_MakeLine([CAST([(0, 0), (1, 1)] AS LineString), CAST([(1, 1), (2, 2)] AS LineString)])), ST_AsText(ST_MakeLine([CAST([(0, 0), (1, 1)] AS LineString), CAST([(1, 1), (2, 2)] AS LineString)]));
SELECT toTypeName(ST_MakeLine(['POINT(1 2)', 'POINT(3 4)'])), ST_AsText(ST_MakeLine(['POINT(1 2)', 'POINT(3 4)']));
SELECT toTypeName(ST_LineFromMultiPoint(CAST([(1, 2), (3, 4), (5, 6)] AS MultiPoint))), ST_AsText(ST_LineFromMultiPoint(CAST([(1, 2), (3, 4), (5, 6)] AS MultiPoint)));
SELECT toTypeName(ST_MakePolygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString))), ST_AsText(ST_MakePolygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString)));
SELECT toTypeName(ST_MakePolygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), [CAST([(2, 1), (8, 1), (8, 7), (2, 1)] AS LineString)])), ST_AsText(ST_MakePolygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), [CAST([(2, 1), (8, 1), (8, 7), (2, 1)] AS LineString)]));
SELECT toTypeName(ST_Polygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), 4326)), ST_AsText(ST_Polygon(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), 4326));
SELECT toTypeName(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((1, 2) AS Point))), ST_AsText(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((1, 2) AS Point)));
SELECT toTypeName(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((1, 2) AS Point), 0)), ST_AsText(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((1, 2) AS Point), 0));
SELECT toTypeName(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((nan, nan) AS Point))), ST_AsText(ST_AddPoint(CAST([(0, 0), (3, 4)] AS LineString), CAST((nan, nan) AS Point)));
SELECT toTypeName(ST_RemovePoint(CAST([(0, 0), (3, 4), (6, 0)] AS LineString), 1)), ST_AsText(ST_RemovePoint(CAST([(0, 0), (3, 4), (6, 0)] AS LineString), 1));
SELECT toTypeName(ST_SetPoint(CAST([(0, 0), (3, 4), (6, 0)] AS LineString), 1, CAST((1, 2) AS Point))), ST_AsText(ST_SetPoint(CAST([(0, 0), (3, 4), (6, 0)] AS LineString), 1, CAST((1, 2) AS Point)));
SELECT toTypeName(ST_Reverse(point)), toTypeName(ST_Reverse(multipoint)), toTypeName(ST_Reverse(line)), toTypeName(ST_Reverse(multiline)), toTypeName(ST_Reverse(ring)), toTypeName(ST_Reverse(polygon)), toTypeName(ST_Reverse(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Reverse(point)), ST_AsText(ST_Reverse(multipoint)), ST_AsText(ST_Reverse(line)), ST_AsText(ST_Reverse(multiline)), ST_AsText(ST_Reverse(ring)), ST_AsText(ST_Reverse(polygon)), ST_AsText(ST_Reverse(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_ForcePolygonCW(point)), toTypeName(ST_ForcePolygonCW(multipoint)), toTypeName(ST_ForcePolygonCW(line)), toTypeName(ST_ForcePolygonCW(multiline)), toTypeName(ST_ForcePolygonCW(ring)), toTypeName(ST_ForcePolygonCW(polygon)), toTypeName(ST_ForcePolygonCW(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_ForcePolygonCW(point)), ST_AsText(ST_ForcePolygonCW(multipoint)), ST_AsText(ST_ForcePolygonCW(line)), ST_AsText(ST_ForcePolygonCW(multiline)), ST_AsText(ST_ForcePolygonCW(ring)), ST_AsText(ST_ForcePolygonCW(polygon)), ST_AsText(ST_ForcePolygonCW(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_ForcePolygonCCW(point)), toTypeName(ST_ForcePolygonCCW(multipoint)), toTypeName(ST_ForcePolygonCCW(line)), toTypeName(ST_ForcePolygonCCW(multiline)), toTypeName(ST_ForcePolygonCCW(ring)), toTypeName(ST_ForcePolygonCCW(polygon)), toTypeName(ST_ForcePolygonCCW(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_ForcePolygonCCW(point)), ST_AsText(ST_ForcePolygonCCW(multipoint)), ST_AsText(ST_ForcePolygonCCW(line)), ST_AsText(ST_ForcePolygonCCW(multiline)), ST_AsText(ST_ForcePolygonCCW(ring)), ST_AsText(ST_ForcePolygonCCW(polygon)), ST_AsText(ST_ForcePolygonCCW(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_ForceRHR(point)), toTypeName(ST_ForceRHR(multipoint)), toTypeName(ST_ForceRHR(line)), toTypeName(ST_ForceRHR(multiline)), toTypeName(ST_ForceRHR(ring)), toTypeName(ST_ForceRHR(polygon)), toTypeName(ST_ForceRHR(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_ForceRHR(point)), ST_AsText(ST_ForceRHR(multipoint)), ST_AsText(ST_ForceRHR(line)), ST_AsText(ST_ForceRHR(multiline)), ST_AsText(ST_ForceRHR(ring)), ST_AsText(ST_ForceRHR(polygon)), ST_AsText(ST_ForceRHR(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_CollectionExtract(point)), toTypeName(ST_CollectionExtract(multipoint)), toTypeName(ST_CollectionExtract(line)), toTypeName(ST_CollectionExtract(multiline)), toTypeName(ST_CollectionExtract(ring)), toTypeName(ST_CollectionExtract(polygon)), toTypeName(ST_CollectionExtract(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_CollectionExtract(point)), ST_AsText(ST_CollectionExtract(multipoint)), ST_AsText(ST_CollectionExtract(line)), ST_AsText(ST_CollectionExtract(multiline)), ST_AsText(ST_CollectionExtract(ring)), ST_AsText(ST_CollectionExtract(polygon)), ST_AsText(ST_CollectionExtract(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_CollectionExtract(point, 1)), toTypeName(ST_CollectionExtract(multipoint, 1)), toTypeName(ST_CollectionExtract(line, 1)), toTypeName(ST_CollectionExtract(multiline, 1)), toTypeName(ST_CollectionExtract(ring, 1)), toTypeName(ST_CollectionExtract(polygon, 1)), toTypeName(ST_CollectionExtract(multipolygon, 1)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_CollectionExtract(point, 1)), ST_AsText(ST_CollectionExtract(multipoint, 1)), ST_AsText(ST_CollectionExtract(line, 1)), ST_AsText(ST_CollectionExtract(multiline, 1)), ST_AsText(ST_CollectionExtract(ring, 1)), ST_AsText(ST_CollectionExtract(polygon, 1)), ST_AsText(ST_CollectionExtract(multipolygon, 1)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Normalize(point)), toTypeName(ST_Normalize(multipoint)), toTypeName(ST_Normalize(line)), toTypeName(ST_Normalize(multiline)), toTypeName(ST_Normalize(ring)), toTypeName(ST_Normalize(polygon)), toTypeName(ST_Normalize(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Normalize(point)), ST_AsText(ST_Normalize(multipoint)), ST_AsText(ST_Normalize(line)), ST_AsText(ST_Normalize(multiline)), ST_AsText(ST_Normalize(ring)), ST_AsText(ST_Normalize(polygon)), ST_AsText(ST_Normalize(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_RemoveRepeatedPoints(point)), toTypeName(ST_RemoveRepeatedPoints(multipoint)), toTypeName(ST_RemoveRepeatedPoints(line)), toTypeName(ST_RemoveRepeatedPoints(multiline)), toTypeName(ST_RemoveRepeatedPoints(ring)), toTypeName(ST_RemoveRepeatedPoints(polygon)), toTypeName(ST_RemoveRepeatedPoints(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_RemoveRepeatedPoints(point)), ST_AsText(ST_RemoveRepeatedPoints(multipoint)), ST_AsText(ST_RemoveRepeatedPoints(line)), ST_AsText(ST_RemoveRepeatedPoints(multiline)), ST_AsText(ST_RemoveRepeatedPoints(ring)), ST_AsText(ST_RemoveRepeatedPoints(polygon)), ST_AsText(ST_RemoveRepeatedPoints(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_RemoveRepeatedPoints(point, 5)), toTypeName(ST_RemoveRepeatedPoints(line, 5)), toTypeName(ST_RemoveRepeatedPoints(ring, 5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_RemoveRepeatedPoints(point, 5)), ST_AsText(ST_RemoveRepeatedPoints(line, 5)), ST_AsText(ST_RemoveRepeatedPoints(ring, 5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Segmentize(point, 5)), toTypeName(ST_Segmentize(multipoint, 5)), toTypeName(ST_Segmentize(line, 5)), toTypeName(ST_Segmentize(multiline, 5)), toTypeName(ST_Segmentize(ring, 5)), toTypeName(ST_Segmentize(polygon, 5)), toTypeName(ST_Segmentize(multipolygon, 5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Segmentize(point, 5), 9), ST_AsText(ST_Segmentize(multipoint, 5), 9), ST_AsText(ST_Segmentize(line, 5), 9), ST_AsText(ST_Segmentize(multiline, 5), 9), ST_AsText(ST_Segmentize(ring, 5), 9), ST_AsText(ST_Segmentize(polygon, 5), 9), ST_AsText(ST_Segmentize(multipolygon, 5), 9) FROM geometries ORDER BY id;
SELECT toTypeName(ST_SnapToGrid(point, 4)), toTypeName(ST_SnapToGrid(multipoint, 4)), toTypeName(ST_SnapToGrid(line, 4)), toTypeName(ST_SnapToGrid(multiline, 4)), toTypeName(ST_SnapToGrid(ring, 4)), toTypeName(ST_SnapToGrid(polygon, 4)), toTypeName(ST_SnapToGrid(multipolygon, 4)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_SnapToGrid(point, 4)), ST_AsText(ST_SnapToGrid(multipoint, 4)), ST_AsText(ST_SnapToGrid(line, 4)), ST_AsText(ST_SnapToGrid(multiline, 4)), ST_AsText(ST_SnapToGrid(ring, 4)), ST_AsText(ST_SnapToGrid(polygon, 4)), ST_AsText(ST_SnapToGrid(multipolygon, 4)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_SnapToGrid(point, 3, 5)), toTypeName(ST_SnapToGrid(line, 3, 5)), toTypeName(ST_SnapToGrid(ring, 3, 5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_SnapToGrid(point, 3, 5)), ST_AsText(ST_SnapToGrid(line, 3, 5)), ST_AsText(ST_SnapToGrid(ring, 3, 5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_SnapToGrid(point, 1, 1, 4, 4)), toTypeName(ST_SnapToGrid(line, 1, 1, 4, 4)), toTypeName(ST_SnapToGrid(ring, 1, 1, 4, 4)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_SnapToGrid(point, 1, 1, 4, 4)), ST_AsText(ST_SnapToGrid(line, 1, 1, 4, 4)), ST_AsText(ST_SnapToGrid(ring, 1, 1, 4, 4)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_SnapToGrid(point, CAST((1, 1) AS Point), 4, 4, 0, 0)), toTypeName(ST_SnapToGrid(line, CAST((1, 1) AS Point), 4, 4, 0, 0)), toTypeName(ST_SnapToGrid(ring, CAST((1, 1) AS Point), 4, 4, 0, 0)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_SnapToGrid(point, CAST((1, 1) AS Point), 4, 4, 0, 0)), ST_AsText(ST_SnapToGrid(line, CAST((1, 1) AS Point), 4, 4, 0, 0)), ST_AsText(ST_SnapToGrid(ring, CAST((1, 1) AS Point), 4, 4, 0, 0)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_SwapOrdinates(point, 'xy')), toTypeName(ST_SwapOrdinates(multipoint, 'xy')), toTypeName(ST_SwapOrdinates(line, 'xy')), toTypeName(ST_SwapOrdinates(multiline, 'xy')), toTypeName(ST_SwapOrdinates(ring, 'xy')), toTypeName(ST_SwapOrdinates(polygon, 'xy')), toTypeName(ST_SwapOrdinates(multipolygon, 'xy')) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_SwapOrdinates(point, 'xy')), ST_AsText(ST_SwapOrdinates(multipoint, 'xy')), ST_AsText(ST_SwapOrdinates(line, 'xy')), ST_AsText(ST_SwapOrdinates(multiline, 'xy')), ST_AsText(ST_SwapOrdinates(ring, 'xy')), ST_AsText(ST_SwapOrdinates(polygon, 'xy')), ST_AsText(ST_SwapOrdinates(multipolygon, 'xy')) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Scroll(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), CAST((10, 10) AS Point))), ST_AsText(ST_Scroll(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS LineString), CAST((10, 10) AS Point)));
SELECT toTypeName(ST_QuantizeCoordinates(point, 0)), toTypeName(ST_QuantizeCoordinates(multipoint, 0)), toTypeName(ST_QuantizeCoordinates(line, 0)), toTypeName(ST_QuantizeCoordinates(multiline, 0)), toTypeName(ST_QuantizeCoordinates(ring, 0)), toTypeName(ST_QuantizeCoordinates(polygon, 0)), toTypeName(ST_QuantizeCoordinates(multipolygon, 0)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_QuantizeCoordinates(point, 0)), ST_AsText(ST_QuantizeCoordinates(multipoint, 0)), ST_AsText(ST_QuantizeCoordinates(line, 0)), ST_AsText(ST_QuantizeCoordinates(multiline, 0)), ST_AsText(ST_QuantizeCoordinates(ring, 0)), ST_AsText(ST_QuantizeCoordinates(polygon, 0)), ST_AsText(ST_QuantizeCoordinates(multipolygon, 0)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_QuantizeCoordinates(point, 1, 2)), toTypeName(ST_QuantizeCoordinates(line, 1, 2)), toTypeName(ST_QuantizeCoordinates(ring, 1, 2)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_QuantizeCoordinates(point, 1, 2)), ST_AsText(ST_QuantizeCoordinates(line, 1, 2)), ST_AsText(ST_QuantizeCoordinates(ring, 1, 2)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_QuantizeCoordinates(CAST((100.123456, 0.123456) AS Point), 0)), ST_AsText(ST_QuantizeCoordinates(CAST((100.123456, 0.123456) AS Point), 0));
SELECT toTypeName(ST_QuantizeCoordinates(CAST([[(0.001, 0.002), (1000.5, 2000.25)], [(1.1, 2.2), (3.3, 4.4)]] AS MultiLineString), 0)), ST_AsText(ST_QuantizeCoordinates(CAST([[(0.001, 0.002), (1000.5, 2000.25)], [(1.1, 2.2), (3.3, 4.4)]] AS MultiLineString), 0));
SELECT toTypeName(ST_QuantizeCoordinates(CAST([(0.1, 0.1), (10.7, 0.3), (10.9, 10.2), (0.1, 0.1)] AS Ring), 0)), ST_AsText(ST_QuantizeCoordinates(CAST([(0.1, 0.1), (10.7, 0.3), (10.9, 10.2), (0.1, 0.1)] AS Ring), 0));
SELECT toTypeName(ST_QuantizeCoordinates(CAST([(1.23456789, 9.87654321), (123.456789, 987.654321)] AS LineString), 1, 2)), ST_AsText(ST_QuantizeCoordinates(CAST([(1.23456789, 9.87654321), (123.456789, 987.654321)] AS LineString), 1, 2));
SELECT toTypeName(ST_ShiftLongitude(point)), toTypeName(ST_ShiftLongitude(multipoint)), toTypeName(ST_ShiftLongitude(line)), toTypeName(ST_ShiftLongitude(multiline)), toTypeName(ST_ShiftLongitude(ring)), toTypeName(ST_ShiftLongitude(polygon)), toTypeName(ST_ShiftLongitude(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_ShiftLongitude(point)), ST_AsText(ST_ShiftLongitude(multipoint)), ST_AsText(ST_ShiftLongitude(line)), ST_AsText(ST_ShiftLongitude(multiline)), ST_AsText(ST_ShiftLongitude(ring)), ST_AsText(ST_ShiftLongitude(polygon)), ST_AsText(ST_ShiftLongitude(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_ShiftLongitude(CAST((-170, 10) AS Point))), ST_AsText(ST_ShiftLongitude(CAST((-170, 10) AS Point)));
SELECT toTypeName(ST_ShiftLongitude(CAST([(-170, 10), (170, 20), (190, 0)] AS MultiPoint))), ST_AsText(ST_ShiftLongitude(CAST([(-170, 10), (170, 20), (190, 0)] AS MultiPoint)));
SELECT toTypeName(ST_ShiftLongitude(CAST([(-10, 0), (10, 0), (10, 10), (-10, 0)] AS Ring))), ST_AsText(ST_ShiftLongitude(CAST([(-10, 0), (10, 0), (10, 10), (-10, 0)] AS Ring)));
SELECT toTypeName(ST_ShiftLongitude(CAST([[[(-10, 0), (10, 0), (10, 10), (-10, 0)]], [[(190, 0), (200, 0), (200, 10), (190, 0)]]] AS MultiPolygon))), ST_AsText(ST_ShiftLongitude(CAST([[[(-10, 0), (10, 0), (10, 10), (-10, 0)]], [[(190, 0), (200, 0), (200, 10), (190, 0)]]] AS MultiPolygon)));
SELECT toTypeName(ST_LineExtend(CAST([(0, 0), (3, 4)] AS LineString), 5)), ST_AsText(ST_LineExtend(CAST([(0, 0), (3, 4)] AS LineString), 5));
SELECT toTypeName(ST_LineExtend(CAST([(0, 0), (3, 4)] AS LineString), 5, 10)), ST_AsText(ST_LineExtend(CAST([(0, 0), (3, 4)] AS LineString), 5, 10));
SELECT toTypeName(ST_LineExtend(CAST([] AS LineString), 5)), ST_AsText(ST_LineExtend(CAST([] AS LineString), 5));
SELECT toTypeName(ST_RemoveSmallParts(point, 5, 5)), toTypeName(ST_RemoveSmallParts(multipoint, 5, 5)), toTypeName(ST_RemoveSmallParts(line, 5, 5)), toTypeName(ST_RemoveSmallParts(multiline, 5, 5)), toTypeName(ST_RemoveSmallParts(ring, 5, 5)), toTypeName(ST_RemoveSmallParts(polygon, 5, 5)), toTypeName(ST_RemoveSmallParts(multipolygon, 5, 5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_RemoveSmallParts(point, 5, 5)), ST_AsText(ST_RemoveSmallParts(multipoint, 5, 5)), ST_AsText(ST_RemoveSmallParts(line, 5, 5)), ST_AsText(ST_RemoveSmallParts(multiline, 5, 5)), ST_AsText(ST_RemoveSmallParts(ring, 5, 5)), ST_AsText(ST_RemoveSmallParts(polygon, 5, 5)), ST_AsText(ST_RemoveSmallParts(multipolygon, 5, 5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Affine(point, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(multipoint, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(line, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(multiline, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(ring, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(polygon, 2, 0.5, -0.5, 3, 10, 20)), toTypeName(ST_Affine(multipolygon, 2, 0.5, -0.5, 3, 10, 20)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Affine(point, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(multipoint, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(line, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(multiline, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(ring, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(polygon, 2, 0.5, -0.5, 3, 10, 20)), ST_AsText(ST_Affine(multipolygon, 2, 0.5, -0.5, 3, 10, 20)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Affine(point, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)), toTypeName(ST_Affine(line, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)), toTypeName(ST_Affine(ring, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Affine(point, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)), ST_AsText(ST_Affine(line, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)), ST_AsText(ST_Affine(ring, 2, 0.5, 7, -0.5, 3, 7, 7, 7, 7, 10, 20, 7)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Rotate(point, pi() / 6)), toTypeName(ST_Rotate(multipoint, pi() / 6)), toTypeName(ST_Rotate(line, pi() / 6)), toTypeName(ST_Rotate(multiline, pi() / 6)), toTypeName(ST_Rotate(ring, pi() / 6)), toTypeName(ST_Rotate(polygon, pi() / 6)), toTypeName(ST_Rotate(multipolygon, pi() / 6)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Rotate(point, pi() / 6), 9), ST_AsText(ST_Rotate(multipoint, pi() / 6), 9), ST_AsText(ST_Rotate(line, pi() / 6), 9), ST_AsText(ST_Rotate(multiline, pi() / 6), 9), ST_AsText(ST_Rotate(ring, pi() / 6), 9), ST_AsText(ST_Rotate(polygon, pi() / 6), 9), ST_AsText(ST_Rotate(multipolygon, pi() / 6), 9) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Rotate(point, pi() / 6, 5, 7)), toTypeName(ST_Rotate(line, pi() / 6, 5, 7)), toTypeName(ST_Rotate(ring, pi() / 6, 5, 7)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Rotate(point, pi() / 6, 5, 7), 9), ST_AsText(ST_Rotate(line, pi() / 6, 5, 7), 9), ST_AsText(ST_Rotate(ring, pi() / 6, 5, 7), 9) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Rotate(point, pi() / 6, CAST((5, 7) AS Point))), toTypeName(ST_Rotate(line, pi() / 6, CAST((5, 7) AS Point))), toTypeName(ST_Rotate(ring, pi() / 6, CAST((5, 7) AS Point))) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Rotate(point, pi() / 6, CAST((5, 7) AS Point)), 9), ST_AsText(ST_Rotate(line, pi() / 6, CAST((5, 7) AS Point)), 9), ST_AsText(ST_Rotate(ring, pi() / 6, CAST((5, 7) AS Point)), 9) FROM geometries ORDER BY id;
SELECT toTypeName(ST_RotateZ(point, pi() / 6)), toTypeName(ST_RotateZ(line, pi() / 6)), toTypeName(ST_RotateZ(ring, pi() / 6)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_RotateZ(point, pi() / 6), 9), ST_AsText(ST_RotateZ(line, pi() / 6), 9), ST_AsText(ST_RotateZ(ring, pi() / 6), 9) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Scale(point, 2, 0.5)), toTypeName(ST_Scale(multipoint, 2, 0.5)), toTypeName(ST_Scale(line, 2, 0.5)), toTypeName(ST_Scale(multiline, 2, 0.5)), toTypeName(ST_Scale(ring, 2, 0.5)), toTypeName(ST_Scale(polygon, 2, 0.5)), toTypeName(ST_Scale(multipolygon, 2, 0.5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Scale(point, 2, 0.5)), ST_AsText(ST_Scale(multipoint, 2, 0.5)), ST_AsText(ST_Scale(line, 2, 0.5)), ST_AsText(ST_Scale(multiline, 2, 0.5)), ST_AsText(ST_Scale(ring, 2, 0.5)), ST_AsText(ST_Scale(polygon, 2, 0.5)), ST_AsText(ST_Scale(multipolygon, 2, 0.5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Scale(point, 2, 0.5, 7)), toTypeName(ST_Scale(line, 2, 0.5, 7)), toTypeName(ST_Scale(ring, 2, 0.5, 7)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Scale(point, 2, 0.5, 7)), ST_AsText(ST_Scale(line, 2, 0.5, 7)), ST_AsText(ST_Scale(ring, 2, 0.5, 7)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Scale(point, CAST((2, 0.5) AS Point))), toTypeName(ST_Scale(line, CAST((2, 0.5) AS Point))), toTypeName(ST_Scale(ring, CAST((2, 0.5) AS Point))) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Scale(point, CAST((2, 0.5) AS Point))), ST_AsText(ST_Scale(line, CAST((2, 0.5) AS Point))), ST_AsText(ST_Scale(ring, CAST((2, 0.5) AS Point))) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Scale(point, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))), toTypeName(ST_Scale(line, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))), toTypeName(ST_Scale(ring, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Scale(point, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))), ST_AsText(ST_Scale(line, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))), ST_AsText(ST_Scale(ring, CAST((2, 0.5) AS Point), CAST((1, 2) AS Point))) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Translate(point, 10, -1.5)), toTypeName(ST_Translate(multipoint, 10, -1.5)), toTypeName(ST_Translate(line, 10, -1.5)), toTypeName(ST_Translate(multiline, 10, -1.5)), toTypeName(ST_Translate(ring, 10, -1.5)), toTypeName(ST_Translate(polygon, 10, -1.5)), toTypeName(ST_Translate(multipolygon, 10, -1.5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Translate(point, 10, -1.5)), ST_AsText(ST_Translate(multipoint, 10, -1.5)), ST_AsText(ST_Translate(line, 10, -1.5)), ST_AsText(ST_Translate(multiline, 10, -1.5)), ST_AsText(ST_Translate(ring, 10, -1.5)), ST_AsText(ST_Translate(polygon, 10, -1.5)), ST_AsText(ST_Translate(multipolygon, 10, -1.5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Translate(point, 10, -1.5, 5)), toTypeName(ST_Translate(line, 10, -1.5, 5)), toTypeName(ST_Translate(ring, 10, -1.5, 5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Translate(point, 10, -1.5, 5)), ST_AsText(ST_Translate(line, 10, -1.5, 5)), ST_AsText(ST_Translate(ring, 10, -1.5, 5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_TransScale(point, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(multipoint, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(line, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(multiline, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(ring, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(polygon, 1, -1, 2, 0.5)), toTypeName(ST_TransScale(multipolygon, 1, -1, 2, 0.5)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_TransScale(point, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(multipoint, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(line, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(multiline, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(ring, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(polygon, 1, -1, 2, 0.5)), ST_AsText(ST_TransScale(multipolygon, 1, -1, 2, 0.5)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Force2D(point)), toTypeName(ST_Force2D(multipoint)), toTypeName(ST_Force2D(line)), toTypeName(ST_Force2D(multiline)), toTypeName(ST_Force2D(ring)), toTypeName(ST_Force2D(polygon)), toTypeName(ST_Force2D(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Force2D(point)), ST_AsText(ST_Force2D(multipoint)), ST_AsText(ST_Force2D(line)), ST_AsText(ST_Force2D(multiline)), ST_AsText(ST_Force2D(ring)), ST_AsText(ST_Force2D(polygon)), ST_AsText(ST_Force2D(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_BoundingDiagonal(point)), toTypeName(ST_BoundingDiagonal(multipoint)), toTypeName(ST_BoundingDiagonal(line)), toTypeName(ST_BoundingDiagonal(multiline)), toTypeName(ST_BoundingDiagonal(ring)), toTypeName(ST_BoundingDiagonal(polygon)), toTypeName(ST_BoundingDiagonal(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_BoundingDiagonal(point)), ST_AsText(ST_BoundingDiagonal(multipoint)), ST_AsText(ST_BoundingDiagonal(line)), ST_AsText(ST_BoundingDiagonal(multiline)), ST_AsText(ST_BoundingDiagonal(ring)), ST_AsText(ST_BoundingDiagonal(polygon)), ST_AsText(ST_BoundingDiagonal(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_BoundingDiagonal(point, true)), toTypeName(ST_BoundingDiagonal(line, true)), toTypeName(ST_BoundingDiagonal(ring, true)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_BoundingDiagonal(point, true)), ST_AsText(ST_BoundingDiagonal(line, true)), ST_AsText(ST_BoundingDiagonal(ring, true)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Expand(point, 1)), toTypeName(ST_Expand(multipoint, 1)), toTypeName(ST_Expand(line, 1)), toTypeName(ST_Expand(multiline, 1)), toTypeName(ST_Expand(ring, 1)), toTypeName(ST_Expand(polygon, 1)), toTypeName(ST_Expand(multipolygon, 1)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Expand(point, 1)), ST_AsText(ST_Expand(multipoint, 1)), ST_AsText(ST_Expand(line, 1)), ST_AsText(ST_Expand(multiline, 1)), ST_AsText(ST_Expand(ring, 1)), ST_AsText(ST_Expand(polygon, 1)), ST_AsText(ST_Expand(multipolygon, 1)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Expand(point, 1, 2)), toTypeName(ST_Expand(line, 1, 2)), toTypeName(ST_Expand(ring, 1, 2)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Expand(point, 1, 2)), ST_AsText(ST_Expand(line, 1, 2)), ST_AsText(ST_Expand(ring, 1, 2)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Expand(line, 1, 2, 3)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Expand(line, 1, 2, 3)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Expand(line, 1, 2, 3, 4)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Expand(line, 1, 2, 3, 4)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Points(point)), toTypeName(ST_Points(multipoint)), toTypeName(ST_Points(line)), toTypeName(ST_Points(multiline)), toTypeName(ST_Points(ring)), toTypeName(ST_Points(polygon)), toTypeName(ST_Points(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Points(point)), ST_AsText(ST_Points(multipoint)), ST_AsText(ST_Points(line)), ST_AsText(ST_Points(multiline)), ST_AsText(ST_Points(ring)), ST_AsText(ST_Points(polygon)), ST_AsText(ST_Points(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_StartPoint(point)), toTypeName(ST_StartPoint(multipoint)), toTypeName(ST_StartPoint(line)), toTypeName(ST_StartPoint(multiline)), toTypeName(ST_StartPoint(ring)), toTypeName(ST_StartPoint(polygon)), toTypeName(ST_StartPoint(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_StartPoint(point)), ST_AsText(ST_StartPoint(multipoint)), ST_AsText(ST_StartPoint(line)), ST_AsText(ST_StartPoint(multiline)), ST_AsText(ST_StartPoint(ring)), ST_AsText(ST_StartPoint(polygon)), ST_AsText(ST_StartPoint(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_EndPoint(line)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_EndPoint(line)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Envelope(point)), toTypeName(ST_Envelope(multipoint)), toTypeName(ST_Envelope(line)), toTypeName(ST_Envelope(multiline)), toTypeName(ST_Envelope(ring)), toTypeName(ST_Envelope(polygon)), toTypeName(ST_Envelope(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Envelope(point)), ST_AsText(ST_Envelope(multipoint)), ST_AsText(ST_Envelope(line)), ST_AsText(ST_Envelope(multiline)), ST_AsText(ST_Envelope(ring)), ST_AsText(ST_Envelope(polygon)), ST_AsText(ST_Envelope(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_Boundary(point)), toTypeName(ST_Boundary(multipoint)), toTypeName(ST_Boundary(line)), toTypeName(ST_Boundary(ring)), toTypeName(ST_Boundary(polygon)), toTypeName(ST_Boundary(multipolygon)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_Boundary(point)), ST_AsText(ST_Boundary(multipoint)), ST_AsText(ST_Boundary(line)), ST_AsText(ST_Boundary(ring)), ST_AsText(ST_Boundary(polygon)), ST_AsText(ST_Boundary(multipolygon)) FROM geometries ORDER BY id;
SELECT toTypeName(ST_GeometryN(point, 1)), toTypeName(ST_GeometryN(multipoint, 1)), toTypeName(ST_GeometryN(line, 1)), toTypeName(ST_GeometryN(multiline, 1)), toTypeName(ST_GeometryN(ring, 1)), toTypeName(ST_GeometryN(polygon, 1)), toTypeName(ST_GeometryN(multipolygon, 1)) FROM geometries LIMIT 1;
SELECT ST_AsText(ST_GeometryN(point, 1)), ST_AsText(ST_GeometryN(multipoint, 1)), ST_AsText(ST_GeometryN(line, 1)), ST_AsText(ST_GeometryN(multiline, 1)), ST_AsText(ST_GeometryN(ring, 1)), ST_AsText(ST_GeometryN(polygon, 1)), ST_AsText(ST_GeometryN(multipolygon, 1)) FROM geometries ORDER BY id;
SELECT ST_GeometryType(point), ST_GeometryType(multipoint), ST_GeometryType(line), ST_GeometryType(multiline), ST_GeometryType(ring), ST_GeometryType(polygon), ST_GeometryType(multipolygon) FROM geometries ORDER BY id;
SELECT ST_Dimension(point), ST_Dimension(multipoint), ST_Dimension(line), ST_Dimension(multiline), ST_Dimension(ring), ST_Dimension(polygon), ST_Dimension(multipolygon) FROM geometries ORDER BY id;
SELECT ST_CoordDim(point), ST_CoordDim(multipoint), ST_CoordDim(line), ST_CoordDim(multiline), ST_CoordDim(ring), ST_CoordDim(polygon), ST_CoordDim(multipolygon) FROM geometries ORDER BY id;
SELECT ST_NPoints(point), ST_NPoints(multipoint), ST_NPoints(line), ST_NPoints(multiline), ST_NPoints(ring), ST_NPoints(polygon), ST_NPoints(multipolygon) FROM geometries ORDER BY id;
SELECT ST_NumGeometries(point), ST_NumGeometries(multipoint), ST_NumGeometries(line), ST_NumGeometries(multiline), ST_NumGeometries(ring), ST_NumGeometries(polygon), ST_NumGeometries(multipolygon) FROM geometries ORDER BY id;
SELECT ST_NRings(point), ST_NRings(multipoint), ST_NRings(line), ST_NRings(multiline), ST_NRings(ring), ST_NRings(polygon), ST_NRings(multipolygon) FROM geometries ORDER BY id;
SELECT ST_IsEmpty(point), ST_IsEmpty(multipoint), ST_IsEmpty(line), ST_IsEmpty(multiline), ST_IsEmpty(ring), ST_IsEmpty(polygon), ST_IsEmpty(multipolygon) FROM geometries ORDER BY id;
SELECT ST_IsClosed(point), ST_IsClosed(multipoint), ST_IsClosed(line), ST_IsClosed(multiline), ST_IsClosed(ring), ST_IsClosed(polygon), ST_IsClosed(multipolygon) FROM geometries ORDER BY id;
SELECT ST_IsCollection(point), ST_IsCollection(multipoint), ST_IsCollection(line), ST_IsCollection(multiline), ST_IsCollection(ring), ST_IsCollection(polygon), ST_IsCollection(multipolygon) FROM geometries ORDER BY id;
SELECT ST_IsPolygonCW(point), ST_IsPolygonCW(multipoint), ST_IsPolygonCW(line), ST_IsPolygonCW(multiline), ST_IsPolygonCW(ring), ST_IsPolygonCW(polygon), ST_IsPolygonCW(multipolygon) FROM geometries ORDER BY id;
SELECT ST_IsPolygonCCW(point), ST_IsPolygonCCW(multipoint), ST_IsPolygonCCW(line), ST_IsPolygonCCW(multiline), ST_IsPolygonCCW(ring), ST_IsPolygonCCW(polygon), ST_IsPolygonCCW(multipolygon) FROM geometries ORDER BY id;
SELECT ST_XMin(point), ST_XMin(multipoint), ST_XMin(line), ST_XMin(multiline), ST_XMin(ring), ST_XMin(polygon), ST_XMin(multipolygon) FROM geometries ORDER BY id;
SELECT ST_XMax(point), ST_XMax(multipoint), ST_XMax(line), ST_XMax(multiline), ST_XMax(ring), ST_XMax(polygon), ST_XMax(multipolygon) FROM geometries ORDER BY id;
SELECT ST_YMin(point), ST_YMin(multipoint), ST_YMin(line), ST_YMin(multiline), ST_YMin(ring), ST_YMin(polygon), ST_YMin(multipolygon) FROM geometries ORDER BY id;
SELECT ST_YMax(point), ST_YMax(multipoint), ST_YMax(line), ST_YMax(multiline), ST_YMax(ring), ST_YMax(polygon), ST_YMax(multipolygon) FROM geometries ORDER BY id;
SELECT ST_NumPoints(line) FROM geometries ORDER BY id;
SELECT ST_NumInteriorRings(ring), ST_NumInteriorRings(polygon) FROM geometries ORDER BY id;
SELECT ST_X(point) FROM geometries ORDER BY id;
SELECT ST_Y(point) FROM geometries ORDER BY id;
SELECT ST_OrderingEquals(point, point), ST_OrderingEquals(multipoint, multipoint), ST_OrderingEquals(line, line), ST_OrderingEquals(multiline, multiline), ST_OrderingEquals(ring, ring), ST_OrderingEquals(polygon, polygon), ST_OrderingEquals(multipolygon, multipolygon) FROM geometries ORDER BY id;
SELECT ST_OrderingEquals(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring), CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]] AS Polygon)), ST_OrderingEquals(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]] AS Polygon), CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (2, 4), (4, 4), (4, 2), (2, 2)]] AS Polygon)), ST_OrderingEquals(CAST([(0, 0), (3, 4), (3, 4), (6, 0)] AS LineString), CAST([(1, 2), (3, 4), (1, 2)] AS MultiPoint)), ST_OrderingEquals(CAST((1, 2) AS Point), 'POINT(1 2)');
SELECT replaceAll(ST_Summary(point), '\n', '|'), replaceAll(ST_Summary(multipoint), '\n', '|'), replaceAll(ST_Summary(line), '\n', '|'), replaceAll(ST_Summary(multiline), '\n', '|'), replaceAll(ST_Summary(ring), '\n', '|'), replaceAll(ST_Summary(polygon), '\n', '|'), replaceAll(ST_Summary(multipolygon), '\n', '|') FROM geometries ORDER BY id;
DROP TABLE geometries;

-- The names of ClickHouse: the reference is the result of the function of PostGIS that the name stands for.
SELECT asText(makePoint(1, 2)), asText(makeLine('POINT(1 2)', 'POINT(3 4)')), asText(lineFromMultiPoint('MULTIPOINT((1 2),(3 4))')), asText(makePolygon('LINESTRING(0 0,1 0,1 1,0 0)')), asText(makeEnvelope(0, 0, 1, 1)), asText(makeBox2D('POINT(0 0)', 'POINT(1 1)')), asText(geometryCollect('POINT(1 2)', 'POINT(3 4)')), asText(tileEnvelope(1, 0, 1, 'LINESTRING(0 0,8 8)')), asText(hexagonGridCell(2, 0, 0), 9), asText(squareGridCell(1, 0, 0)), length(hexagonGrid(1, 'POINT(0 0)')), length(squareGrid(1, 'POINT(0.5 0.5)'));
SELECT geometryType('POINT(1 2)'), geometryDimension('POINT(1 2)'), coordDim('POINT(1 2)'), nPoints('LINESTRING(0 0,1 1)'), numPoints('LINESTRING(0 0,1 1)'), numGeometries('MULTIPOINT((1 2),(3 4))'), asText(geometryN('MULTIPOINT((1 2),(3 4))', 2)), numInteriorRings('POLYGON((0 0,1 0,1 1,0 0))'), nRings('POLYGON((0 0,1 0,1 1,0 0))'), asText(startPoint('LINESTRING(0 0,1 1)')), asText(endPoint('LINESTRING(0 0,1 1)')), geometryIsEmpty('POINT(1 2)'), geometryIsClosed('LINESTRING(0 0,1 1)'), geometryIsCollection('MULTIPOINT((1 2))'), pointX('POINT(1 2)'), pointY('POINT(1 2)'), xMin('LINESTRING(0 0,1 1)'), xMax('LINESTRING(0 0,1 1)'), yMin('LINESTRING(0 0,1 1)'), yMax('LINESTRING(0 0,1 1)');
SELECT asText(envelope('LINESTRING(0 0,1 1)')), asText(boundingDiagonal('LINESTRING(0 0,1 1)')), asText(expandEnvelope('POINT(1 2)', 1)), asText(geometryPoints('LINESTRING(0 0,1 1)')), asText(boundary('LINESTRING(0 0,1 1)')), isPolygonCW('POLYGON((0 0,1 0,1 1,0 0))'), isPolygonCCW('POLYGON((0 0,1 0,1 1,0 0))'), geometrySummary('POINT(1 2)'), length(geometryDump('MULTIPOINT((1 2),(3 4))')), length(dumpPoints('LINESTRING(0 0,1 1)')), length(dumpRings('POLYGON((0 0,1 0,1 1,0 0))')), length(dumpSegments('LINESTRING(0 0,1 1,2 2)')), orderingEquals('POINT(1 2)', 'POINT(1 2)'), asText(force2D('POINT(1 2)'));
SELECT asText(addPoint('LINESTRING(0 0,1 1)', 'POINT(2 2)')), asText(removePoint('LINESTRING(0 0,1 1,2 2)', 0)), asText(setPoint('LINESTRING(0 0,1 1)', 0, 'POINT(2 2)')), asText(geometryReverse('LINESTRING(0 0,1 1)')), asText(forcePolygonCW('POLYGON((0 0,1 0,1 1,0 0))')), asText(forcePolygonCCW('POLYGON((0 0,1 1,1 0,0 0))')), asText(forceRHR('POLYGON((0 0,1 0,1 1,0 0))')), asText(geometryMulti('POINT(1 2)')), asText(collectionExtract('POINT(1 2)')), asText(collectionHomogenize('MULTIPOINT((1 2))')), asText(geometryNormalize('LINESTRING(1 1,0 0)')), asText(removeRepeatedPoints('LINESTRING(0 0,0 0,1 1)'));
SELECT asText(segmentizeCartesian('LINESTRING(0 0,2 0)', 1)), asText(snapToGrid('POINT(1.4 1.6)', 1)), asText(swapOrdinates('POINT(1 2)', 'xy')), asText(geometryScroll('LINESTRING(0 0,1 0,1 1,0 0)', 'POINT(1 0)')), asText(quantizeCoordinates('POINT(1.25 2.75)', 0)), asText(shiftLongitude('POINT(-10 0)')), asText(lineExtend('LINESTRING(0 0,3 4)', 5)), asText(removeSmallParts('LINESTRING(0 0,1 1)', 5, 5)), asText(geometryAffine('POINT(1 2)', 1, 0, 0, 1, 1, 1)), asText(geometryRotate('POINT(1 2)', pi() / 6, 5, 7), 9), asText(geometryScale('POINT(1 2)', 2, 2)), asText(geometryTranslate('POINT(1 2)', 1, 1)), asText(geometryTransScale('POINT(1 2)', 1, 1, 2, 2));

-- The queries of ClickHouse only: the types of the results, the rows without a result, the rings that are not closed, NULLs.
SELECT toTypeName(makePoint(1, 2)), makePoint(1, 2), toTypeName(ST_Point(1, CAST(2 AS Nullable(Float64)))), toTypeName(ST_MakePoint(1, NULL));
SELECT ST_Point(number, number + 0.5) FROM numbers(3);
SELECT toTypeName(ST_MakeLine('POINT(1 2)', 'POINT(3 4)')), toTypeName(ST_MakeLine(ST_GeomFromText('POINT(1 2)'), CAST((3, 4) AS Point)));
SELECT toTypeName(ST_MakeLine(CAST([] AS Array(String)))), ST_AsText(ST_MakeLine(CAST([] AS Array(String))));
SELECT toTypeName(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)')), toTypeName(ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', ['LINESTRING(2 1,8 1,8 7,2 1)']));
SELECT toTypeName(ST_MakeEnvelope(0, 0, 10, 5)), ST_MakeEnvelope(0, 0, 10, 5), toTypeName(ST_MakeEnvelope(0, 0, 10, 5, 4326)), toTypeName(ST_MakeEnvelope(0, 0, 10, NULL));
SELECT toTypeName(ST_MakeBox2D(CAST((0, 0) AS Point), CAST((10, 5) AS Point))), ST_AsText(ST_MakeBox2D(CAST((0, 0) AS Point), CAST((10, 5) AS Point)));
SELECT toTypeName(ST_Collect(CAST((1, 2) AS Point), CAST((3, 4) AS Point))), ST_AsText(ST_Collect(CAST((1, 2) AS Point), CAST((3, 4) AS Point)));
SELECT ST_AsText(ST_Collect(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring), CAST([[(5, 5), (6, 5), (6, 6), (5, 5)]] AS Polygon)));
SELECT ST_AsText(ST_Collect([CAST((1, 2) AS Point), CAST((3, 4) AS Point)])), ST_AsText(ST_Collect(CAST([] AS Array(String))));
SELECT ST_AsText(ST_Collect(NULL, 'POINT(1 2)')), ST_AsText(ST_Collect('POINT(1 2)', CAST(NULL AS Nullable(String))));
WITH ST_Collect('POINT EMPTY', 'POINT(1 1)') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('POINT(1 1)', 'POINT EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('POINT EMPTY', 'POINT EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(['POINT EMPTY', 'POINT(1 1)', 'POINT EMPTY', 'POINT(2 2)']) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(['POINT EMPTY', 'POINT EMPTY']) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect(CAST((nan, nan) AS Point), CAST((1, 1) AS Point)) AS g SELECT toTypeName(g), ST_AsText(g), ST_NPoints(g), ST_IsEmpty(g);
WITH ST_Collect(materialize('POINT EMPTY'), materialize('POINT(1 1)')) AS g SELECT ST_AsText(g), ST_NPoints(g), ST_IsEmpty(g), ST_AsText(ST_CollectionHomogenize(g)), ST_AsText(ST_Points(g));
WITH ST_Collect('POLYGON EMPTY', 'POLYGON EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
WITH ST_Collect('LINESTRING EMPTY', 'LINESTRING EMPTY') AS g SELECT ST_AsText(g), ST_NPoints(g), ST_NumGeometries(g), ST_IsEmpty(g);
SELECT ST_AsText(ST_Collect(['LINESTRING EMPTY', 'LINESTRING EMPTY', 'LINESTRING EMPTY'])), ST_AsText(ST_Collect(['POLYGON EMPTY']));
SELECT toTypeName(ST_TileEnvelope(2, 1, 1)), toTypeName(ST_TileEnvelope(2, 1, 1, 0.1)), toTypeName(ST_TileEnvelope(2, 1, 1, CAST([(0, 0), (100, 100)] AS LineString))), toTypeName(ST_TileEnvelope(2, 1, 1, 'LINESTRING(0 0,100 100)')), toTypeName(ST_TileEnvelope(2, 1, 1, CAST([(0, 0), (100, 100)] AS LineString), 0.1));
SELECT ST_TileEnvelope(2, 1, 3, CAST([(0, 0), (100, 100)] AS LineString));
SELECT toTypeName(ST_Hexagon(1, 0, 0)), toTypeName(ST_Hexagon(1, 0, 0, CAST((1, 2) AS Point))), toTypeName(ST_Hexagon(1, 0, 0, 'POINT(1 2)')), toTypeName(ST_Square(1, 0, 0)), toTypeName(ST_Square(1, 0, 0, CAST((1, 2) AS Point))), toTypeName(ST_Square(1, 0, 0, 'POINT(1 2)'));
SELECT ST_Square(2, 1, -1), ST_Square(2, 1, -1, CAST((10, 20) AS Point));
SELECT toTypeName(ST_SquareGrid(5, 'POINT(1 1)')), toTypeName(ST_HexagonGrid(5, CAST((1, 1) AS Point))), toTypeName(ST_SquareGrid(5, NULL)), ST_SquareGrid(5, NULL);
SELECT ST_SquareGrid(5, CAST((1, 1) AS Point));
SELECT toTypeName(ST_Dump('POINT(1 2)')), toTypeName(ST_Dump(CAST((1, 2) AS Point))), toTypeName(ST_DumpPoints('POINT(1 2)')), toTypeName(ST_DumpRings(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), toTypeName(ST_DumpSegments('POINT(1 2)')), toTypeName(ST_Dump(NULL));
SELECT ST_DumpPoints(CAST([(0, 0), (3, 4), (6, 0)] AS LineString)), ST_DumpPoints('MULTIPOINT((1 2),(3 4))'), ST_DumpPoints(NULL);
SELECT ST_DumpSegments(CAST([(0, 0), (3, 4), (6, 0)] AS LineString)), ST_DumpRings(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring));
SELECT arrayMap(g -> ST_AsText(g), ST_Dump(CAST([[(0, 0), (1, 1)], [(2, 2), (3, 3)]] AS MultiLineString)));
SELECT toTypeName(ST_Multi(CAST((1, 2) AS Point))), ST_AsText(ST_Multi(CAST((1, 2) AS Point))), ST_AsText(ST_Multi(CAST([(0, 0), (1, 1)] AS LineString))), ST_AsText(ST_Multi(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring))), ST_AsText(ST_Multi(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), ST_AsText(ST_Multi(CAST([(1, 2), (3, 4)] AS MultiPoint))), ST_AsText(ST_Multi(CAST([] AS LineString)));
SELECT ST_AsText(ST_CollectionExtract('MULTIPOINT EMPTY')), ST_AsText(ST_CollectionExtract('MULTILINESTRING(EMPTY,EMPTY)')), ST_AsText(ST_CollectionExtract('MULTIPOLYGON EMPTY', 3)), ST_AsText(ST_CollectionExtract('MULTIPOLYGON EMPTY', 1));
SELECT toTypeName(ST_CollectionHomogenize(CAST([(1, 2)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(1, 2)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(1, 2), (3, 4)] AS MultiPoint))), ST_AsText(ST_CollectionHomogenize(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring)));
SELECT toTypeName(ST_SnapToGrid(CAST([(1.1, 2.2), (1.3, 2.4)] AS LineString), 1)), ST_AsText(ST_SnapToGrid(CAST([(1.1, 2.2), (1.3, 2.4)] AS LineString), 1)), ST_AsText(ST_SnapToGrid(CAST([(1, 1), (1.2, 1), (1.2, 1.2), (1, 1)] AS Ring), 1)), ST_AsText(ST_SnapToGrid(CAST([[(1, 1), (1.2, 1), (1.2, 1.2), (1, 1)]] AS Polygon), 1));
SELECT toTypeName(ST_SnapToGrid(CAST([(0, 0), (3, 4)] AS LineString), 'POINT(1 1)', 4, 4, 0, 0));
SELECT toTypeName(ST_RemoveSmallParts(CAST([(0, 0), (1, 1)] AS LineString), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([(0, 0), (1, 1)] AS LineString), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([(0, 0), (1, 0), (1, 1), (0, 0)] AS Ring), 5, 5)), ST_AsText(ST_RemoveSmallParts(CAST([[(0, 0), (1, 0), (1, 1), (0, 0)]] AS Polygon), 5, 5));
SELECT toTypeName(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, 'POINT(1 1)')), toTypeName(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, CAST((nan, nan) AS Point))), ST_AsText(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, CAST((nan, nan) AS Point))), ST_AsText(ST_Rotate(CAST([(1, 1), (2, 3)] AS LineString), 1, 'POINT EMPTY'));
SELECT toTypeName(ST_Scale(CAST([(1, 2), (3, 4)] AS LineString), 'POINT(2 0.5)')), toTypeName(ST_Scale(CAST([(1, 2), (3, 4)] AS LineString), CAST((2, 2) AS Point), 'POINT(1 2)'));
SELECT toTypeName(ST_GeometryType(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_GeometryType('LINESTRING(0 0,1 1)')), toTypeName(ST_GeometryType(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_GeometryType(NULL));
SELECT toTypeName(ST_Dimension(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_Dimension('LINESTRING(0 0,1 1)')), toTypeName(ST_Dimension(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Dimension(NULL));
SELECT toTypeName(ST_CoordDim(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_CoordDim('LINESTRING(0 0,1 1)')), toTypeName(ST_CoordDim(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_CoordDim(NULL));
SELECT toTypeName(ST_NDims(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NDims('LINESTRING(0 0,1 1)')), toTypeName(ST_NDims(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NDims(NULL));
SELECT toTypeName(ST_NPoints(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NPoints('LINESTRING(0 0,1 1)')), toTypeName(ST_NPoints(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NPoints(NULL));
SELECT toTypeName(ST_NumPoints(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NumPoints('LINESTRING(0 0,1 1)')), toTypeName(ST_NumPoints(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NumPoints(NULL));
SELECT toTypeName(ST_NumGeometries(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NumGeometries('LINESTRING(0 0,1 1)')), toTypeName(ST_NumGeometries(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NumGeometries(NULL));
SELECT toTypeName(ST_NRings(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_NRings('LINESTRING(0 0,1 1)')), toTypeName(ST_NRings(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_NRings(NULL));
SELECT toTypeName(ST_IsEmpty(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsEmpty('LINESTRING(0 0,1 1)')), toTypeName(ST_IsEmpty(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsEmpty(NULL));
SELECT toTypeName(ST_IsClosed(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsClosed('LINESTRING(0 0,1 1)')), toTypeName(ST_IsClosed(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsClosed(NULL));
SELECT toTypeName(ST_IsCollection(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsCollection('LINESTRING(0 0,1 1)')), toTypeName(ST_IsCollection(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsCollection(NULL));
SELECT toTypeName(ST_IsPolygonCW(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsPolygonCW('LINESTRING(0 0,1 1)')), toTypeName(ST_IsPolygonCW(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsPolygonCW(NULL));
SELECT toTypeName(ST_IsPolygonCCW(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_IsPolygonCCW('LINESTRING(0 0,1 1)')), toTypeName(ST_IsPolygonCCW(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_IsPolygonCCW(NULL));
SELECT toTypeName(ST_XMin(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_XMin('LINESTRING(0 0,1 1)')), toTypeName(ST_XMin(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_XMin(NULL));
SELECT toTypeName(ST_XMax(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_XMax('LINESTRING(0 0,1 1)')), toTypeName(ST_XMax(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_XMax(NULL));
SELECT toTypeName(ST_YMin(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_YMin('LINESTRING(0 0,1 1)')), toTypeName(ST_YMin(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_YMin(NULL));
SELECT toTypeName(ST_YMax(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_YMax('LINESTRING(0 0,1 1)')), toTypeName(ST_YMax(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_YMax(NULL));
SELECT toTypeName(ST_Summary(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(ST_Summary('LINESTRING(0 0,1 1)')), toTypeName(ST_Summary(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Summary(NULL));
SELECT toTypeName(ST_NumInteriorRings(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon))), toTypeName(ST_NumInteriorRing('POLYGON((0 0,10 0,10 10,0 0))')), toTypeName(ST_X(CAST((1, 2) AS Point))), toTypeName(ST_Y('POINT(1 2)')), toTypeName(ST_OrderingEquals(CAST((1, 2) AS Point), CAST((1, 2) AS Point))), toTypeName(ST_OrderingEquals(CAST((1, 2) AS Point), 'POINT(1 2)'));
SELECT toTypeName(ST_StartPoint('LINESTRING(0 0,1 1)')), toTypeName(ST_EndPoint(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Points('LINESTRING(0 0,1 1)')), toTypeName(ST_BoundingDiagonal('LINESTRING(0 0,1 1)')), toTypeName(ST_Expand('LINESTRING(0 0,1 1)', 1)), toTypeName(ST_Envelope('LINESTRING(0 0,1 1)')), toTypeName(ST_Force2D('LINESTRING(0 0,1 1)')), toTypeName(ST_Reverse(ST_GeomFromText('LINESTRING(0 0,1 1)'))), toTypeName(ST_Translate(CAST([(0, 0), (1, 1)] AS LineString), CAST(1 AS Nullable(Float64)), 1)), toTypeName(ST_Reverse(CAST('LINESTRING(0 0,1 1)' AS Nullable(String))));
SELECT ST_X(CAST((nan, nan) AS Point)), ST_Y(CAST((nan, nan) AS Point)), ST_XMin(CAST([] AS LineString)), ST_YMax(CAST([] AS Polygon)), ST_NumInteriorRings(CAST([] AS Polygon)), ST_NumPoints(CAST([] AS LineString)), ST_NPoints(CAST((nan, nan) AS Point)), ST_IsEmpty(CAST((nan, nan) AS Point)), ST_IsEmpty(CAST((1, nan) AS Point)), ST_IsClosed(CAST([] AS LineString));
SELECT ST_StartPoint(CAST([] AS LineString)), ST_EndPoint(CAST([] AS LineString)), ST_AsText(ST_StartPoint(CAST([] AS Polygon))), ST_AsText(ST_GeometryN(CAST((1, 2) AS Point), 2)), ST_AsText(ST_BoundingDiagonal(CAST([] AS Polygon))), ST_AsText(ST_Expand(CAST((nan, nan) AS Point), 1)), ST_AsText(ST_Points(CAST([] AS Ring))), ST_AsText(ST_Envelope(CAST([] AS MultiPolygon))), ST_AsText(ST_Boundary(CAST((1, 2) AS Point)));
SELECT ST_NumPoints('POINT(1 2)'), ST_NumInteriorRings('LINESTRING(0 0,1 1)'), ST_AsText(ST_EndPoint('POLYGON((0 0,1 0,1 1,0 0))')), ST_NumPoints(ST_GeomFromText('MULTIPOINT((1 2))')), ST_AsText(ST_EndPoint(materialize('POINT(1 2)')));
SELECT ST_NPoints(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_NPoints(CAST([(0, 0), (10, 0), (10, 10), (0, 0)] AS Ring)), ST_NPoints(CAST([[(0, 0), (10, 0), (10, 10)], [(1, 1), (2, 1), (2, 2)]] AS Polygon));
SELECT ST_Reverse(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_Translate(CAST([[(0, 0), (10, 0), (10, 10)]] AS Polygon), 1, 2), ST_Points(CAST([(0, 0), (10, 0), (10, 10)] AS Ring)), ST_DumpPoints(CAST([(0, 0), (10, 0), (10, 10)] AS Ring));
SELECT ST_Segmentize(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 20), ST_RemoveRepeatedPoints(CAST([[(0, 0), (10, 0), (10, 0), (10, 10)]] AS Polygon)), ST_DumpSegments(CAST([(0, 0), (10, 0), (10, 10)] AS Ring));
SELECT ST_NPoints(CAST([(nan, 0), (1, inf)] AS LineString)), ST_GeometryType(CAST([(nan, 0), (1, inf)] AS LineString)), ST_Reverse(CAST([(nan, 0), (1, inf)] AS LineString)), ST_Points(CAST([(nan, 0), (1, inf)] AS LineString));

-- The errors.
SELECT ST_MakePoint(1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakePoint(1, 2, 3); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakePoint('1', 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeLine('POLYGON((0 0,1 0,1 1,0 0))', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeLine('POINT(1 2)', 'MULTIPOINT((1 2),(3 4))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeLine('POINT(1 2)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeLine([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_LineFromMultiPoint('POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineFromMultiPoint('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,5 5)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,0 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', ['LINESTRING(2 1,8 1,8 7,2 2)']); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakePolygon('LINESTRING(0 0,10 0,10 10,0 0)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeEnvelope(0, 0, 10); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakeEnvelope(0, 0, 10, 5, 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeBox2D('POINT EMPTY', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeBox2D('POINT(1 2)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect('POINT(1 2)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect('MULTIPOINT((1 2))', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Collect(['MULTIPOINT((1 2))']); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(32, 0, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(-1, 0, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 4, 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, -0.75); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2, 0, 0, 'POLYGON EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_TileEnvelope(2.5, 0, 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Hexagon(1, 0, 0, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Square(1, 0, 0, 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Square(1, 0.5, 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_SquareGrid(0.001, 'LINESTRING(0 0,1000 1000)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_HexagonGrid(0.001, 'LINESTRING(0 0,1000 1000)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_SquareGrid(inf, 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_X('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Y('MULTIPOINT((1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_X(CAST([(0, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_DumpRings('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_DumpRings('MULTIPOLYGON(((0 0,10 0,10 10,0 0)))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('POINT(1 2)', 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'LINESTRING(0 0,3 4)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', 3); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', -2); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon), CAST((1, 2) AS Point)); -- { serverError BAD_ARGUMENTS }
SELECT ST_AddPoint('LINESTRING(0 0,3 4)', 'POINT(1 2)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4,6 0)', 3); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4,6 0)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('LINESTRING(0 0,3 4)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_RemovePoint('POINT(1 2)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 3, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', -4, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 0, 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('LINESTRING(0 0,3 4,6 0)', 0, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SetPoint('POINT(1 2)', 0, 'POINT(1 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_CollectionExtract('POINT(1 2)', 4); -- { serverError BAD_ARGUMENTS }
SELECT ST_CollectionExtract('POINT(1 2)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,12 0)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,12 0)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING EMPTY', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_Segmentize('LINESTRING(0 0,1e9 0)', 1); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'LINESTRING(0 0,1 1)', 1, 1, 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'POINT EMPTY', 1, 1, 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 1, 1, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_SnapToGrid('LINESTRING(0 0,3 4)', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'xz'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'x'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 'xyz'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SwapOrdinates('LINESTRING(1 2,3 4)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10)', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT(5 5)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING(0 0,10 0,10 10,0 0)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('POLYGON((0 0,10 0,10 10,0 0))', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scroll('LINESTRING EMPTY', 'POINT(10 10)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_QuantizeCoordinates('POINT(1 2)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_LineExtend('LINESTRING(0 0,3 4)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('LINESTRING(0 0,3 4)', 1, -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('POINT(1 2)', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineExtend('MULTILINESTRING((0 0,3 4))', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Affine('LINESTRING(1 2,3 4)', 1, 0, 0, 1, 0); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Affine('LINESTRING(1 2,3 4)', 1, 0, 0, 1, 0, 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Rotate('LINESTRING(1 1,2 3)', 1, 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Rotate('LINESTRING(1 1,2 3)', 1, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 'LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Scale('LINESTRING(1 2,3 4)', 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_XMin(CAST([(nan, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Envelope(CAST([(inf, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Translate(CAST([(nan, 0), (1, 1)] AS LineString), 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Normalize(CAST([(nan, 0), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_SnapToGrid(CAST([(0, 0), (1, -inf)] AS LineString), 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_IsPolygonCW(CAST([[(0, 0), (nan, 0), (1, 1), (0, 0)]] AS Polygon)); -- { serverError BAD_ARGUMENTS }
SELECT ST_NumPoints(CAST((1, 2) AS Point)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumPoints(CAST([[(0, 0), (10, 0), (10, 10), (0, 0)]] AS Polygon)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_EndPoint(CAST([(1, 2)] AS MultiPoint)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumInteriorRings(CAST([(0, 0), (1, 1)] AS LineString)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NumInteriorRings(CAST([[[(0, 0), (10, 0), (10, 10), (0, 0)]]] AS MultiPolygon)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NPoints(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_NPoints('POINT(1 2)', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_NPoints(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_NPoints('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_Reverse('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometryN('MULTIPOINT((1 2))', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_BoundingDiagonal('POINT(1 2)', 'true'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Expand('POINT(1 2)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Translate('POINT(1 2)', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_OrderingEquals('POINT(1 2)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
