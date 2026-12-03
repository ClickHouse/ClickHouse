-- The functions of the triangulation family: the Delaunay triangulation, the Voronoi diagram, the triangulation of
-- polygons, the concave hull, the inscribed and the empty circle, the simplifications of polygons.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7. Where PostGIS returns a collection
-- of polygons or lines, the result here is a multi-geometry of the same elements in the same order.
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3))'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13))'));
SELECT ST_AsText(ST_DelaunayTriangles('LINESTRING(0 0,5 1,2 4,7 6)'));
SELECT ST_AsText(ST_DelaunayTriangles('POLYGON((0 0,6 1,7 5,2 6,0 0))'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTILINESTRING((0 0,5 1),(2 4,7 6,3 9))'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'));
SELECT ST_AsText(ST_DelaunayTriangles('POINT(1 1)'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0))'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 1),(3 3))'));
SELECT ST_AsText(ST_DelaunayTriangles('POINT EMPTY'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_DelaunayTriangles('POLYGON EMPTY'));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', -1));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13))', 4.5));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 0));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('POLYGON((0 0,6 1,7 5,2 6,0 0))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 1),(3 3))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('POINT(1 1)', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('POINT EMPTY', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5, 1));
SELECT ST_NumGeometries(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0),(1 1),(0 1))'));
SELECT ST_NumGeometries(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))'));
SELECT round(ST_Area(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))')), 9);
SELECT ST_NumGeometries(ST_DelaunayTriangles('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))', 0, 1));
SELECT st_astext(st_delaunaytriangles('MULTIPOINT((0 0),(4 0),(1 3))', 0, 1));
SELECT ST_AsText(ST_DelaunayTriangles(NULL));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3))', NULL));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3))', 0, NULL));
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(2 0))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('LINESTRING(0 0,5 1,2 4,7 6)'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('POLYGON((0 0,6 1,7 5,2 6,0 0))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTILINESTRING((0 0,5 1),(2 4,7 6,3 9))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(1 0),(3 0))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('POINT(1 1)'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('POINT EMPTY'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('LINESTRING EMPTY'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'POINT(20 20)'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'LINESTRING(-5 -5,20 20)'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'POINT(1 1)'), 9);
SELECT ST_AsText(ST_VoronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'), 9);
SELECT ST_NumGeometries(ST_VoronoiPolygons('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))'));
SELECT round(ST_Area(ST_VoronoiPolygons('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))')), 9);
SELECT round(ST_Area(ST_VoronoiPolygons('MULTIPOINT((0 0),(1 0),(2 0),(0 1),(1 1),(2 1),(0 2),(1 2),(2 2))', 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))')), 9);
SELECT ST_AsText(ST_VoronoiPolygons(NULL));
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(2 0))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13))'), 9);
SELECT ST_AsText(ST_VoronoiLines('LINESTRING(0 0,5 1,2 4,7 6)'), 9);
SELECT ST_AsText(ST_VoronoiLines('POLYGON((0 0,6 1,7 5,2 6,0 0))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTILINESTRING((0 0,5 1),(2 4,7 6,3 9))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(1 0),(3 0))'), 9);
SELECT ST_AsText(ST_VoronoiLines('POINT(1 1)'), 9);
SELECT ST_AsText(ST_VoronoiLines('POINT EMPTY'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3))', 0, 'LINESTRING(-5 -5,20 20)'), 9);
SELECT ST_AsText(ST_VoronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', 0.5, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'), 9);
SELECT ST_AsText(ST_VoronoiLines(NULL));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,0 3,4 3,5 0,0 0))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,4 0,1 3,0 0))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,6 1,7 5,2 6,0 0))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'));
SELECT ST_AsText(ST_TriangulatePolygon('MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON((0 0,7 1,8 6,5 3,2 8,0 0))'));
SELECT ST_AsText(ST_TriangulatePolygon('POINT(1 1)'));
SELECT ST_AsText(ST_TriangulatePolygon('LINESTRING(0 0,1 1)'));
SELECT ST_AsText(ST_TriangulatePolygon('MULTIPOINT((1 1),(2 2))'));
SELECT ST_AsText(ST_TriangulatePolygon('POLYGON EMPTY'));
SELECT ST_AsText(ST_TriangulatePolygon('MULTIPOLYGON EMPTY'));
SELECT ST_NumGeometries(ST_TriangulatePolygon('POLYGON((0 0,0 2,3 2,3 0,0 0))'));
SELECT round(ST_Area(ST_TriangulatePolygon('POLYGON((0 0,0 2,3 2,3 0,0 0))')), 9);
SELECT ST_NumGeometries(ST_TriangulatePolygon('POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,3 1,3 3,1 3,1 1))'));
SELECT round(ST_Area(ST_TriangulatePolygon('POLYGON((0 0,0 4,4 4,4 0,0 0),(1 1,3 1,3 3,1 3,1 1))')), 9);
SELECT ST_AsText(ST_TriangulatePolygon(NULL));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 0));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 1));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 1));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 0.3));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 0.3, true));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', 0.3, false));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0, true));
SELECT ST_AsText(ST_ConcaveHull('LINESTRING(0 0,5 5,10 0,5 2)', 0.3));
SELECT ST_AsText(ST_ConcaveHull('MULTILINESTRING((0 0,5 5),(10 0,5 2,6 9))', 0.2));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((3 3),(1 1),(2 2),(0 0))', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((5 5),(1 1))', 0.5));
SELECT ST_AsText(ST_ConcaveHull('POINT(1 1)', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(1 1))', 0));
SELECT ST_AsText(ST_ConcaveHull('POINT EMPTY', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT EMPTY', 0.5));
SELECT ST_AsText(ST_ConcaveHull('LINESTRING EMPTY', 0.5));
SELECT ST_AsText(ST_ConcaveHull('POLYGON EMPTY', 0.5));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOLYGON EMPTY', 0.5));
SELECT ST_AsText(ST_ConcaveHull('POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))', 0));
SELECT ST_AsText(ST_ConcaveHull('POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))', 0.3));
SELECT ST_AsText(ST_ConcaveHull('POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))', 1));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)))', 0));
SELECT round(ST_Area(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0.3)), 9);
SELECT ST_NumGeometries(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0.3));
SELECT round(ST_Area(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0.7)), 9);
SELECT ST_NumGeometries(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0.7));
SELECT round(ST_Area(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 1)), 9);
SELECT ST_NumGeometries(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 1));
SELECT round(ST_Area(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)))', 0.5)), 9);
SELECT round(ST_Area(ST_ConcaveHull('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 0.3, true)), 9);
SELECT ST_AsText(ST_ConcaveHull(NULL, 0.5));
SELECT ST_AsText(ST_ConcaveHull('POINT(1 1)', NULL));
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0.5, NULL));
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,10 10,10 0,0 0))'))).center, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,10 10,10 0,0 0))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 6,9 6,9 0,0 0))'))).center, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 6,9 6,9 0,0 0))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,6 1,7 5,2 6,0 0))'))).center, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,6 1,7 5,2 6,0 0))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'))).radius, 6);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 3,4 0,0 0))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 3,4 0,0 0))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 3,4 0,0 0))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,4 0,0 3,0 0))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,4 0,0 3,0 0))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,4 0,0 3,0 0))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0),(4 4,12 4,12 12,4 12,4 4))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0),(4 4,12 4,12 12,4 12,4 4))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0),(4 4,12 4,12 12,4 12,4 4))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PointFromText('POINT(1 1)'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PointFromText('POINT(1 1)'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PointFromText('POINT(1 1)'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPointFromText('MULTIPOINT((0 0),(10 0),(5 8))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPointFromText('MULTIPOINT((0 0),(10 0),(5 8))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_MPointFromText('MULTIPOINT((0 0),(10 0),(5 8))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MLineFromText('MULTILINESTRING((0 0,10 0),(0 10,10 10))'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MLineFromText('MULTILINESTRING((0 0,10 0),(0 10,10 10))'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_MLineFromText('MULTILINESTRING((0 0,10 0),(0 10,10 10))'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON EMPTY'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON EMPTY'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_PolygonFromText('POLYGON EMPTY'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON EMPTY'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON EMPTY'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_MPolyFromText('MULTIPOLYGON EMPTY'))).radius, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING EMPTY'))).center, 9);
SELECT ST_AsText((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING EMPTY'))).nearest, 9);
SELECT round((ST_MaximumInscribedCircle(ST_LineFromText('LINESTRING EMPTY'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PointFromText('POINT(1 1)'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PointFromText('POINT(1 1)'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_PointFromText('POINT(1 1)'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_LineFromText('LINESTRING(0 0,10 0)'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON((0 0,0 16,16 16,16 0,0 0))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT EMPTY'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT EMPTY'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT EMPTY'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON EMPTY'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON EMPTY'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_PolygonFromText('POLYGON EMPTY'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5)).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5)).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5)).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), -1)).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), -1)).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), -1)).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'), 0.01)).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'), 0.01)).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(2 8),(10 10))'), 0.01)).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'), 0.5)).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'), 0.5)).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MLineFromText('MULTILINESTRING((0 0,16 0),(0 16,16 16))'), 0.5)).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON((-8 -8,40 -8,40 40,-8 40,-8 -8))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON((-8 -8,40 -8,40 40,-8 40,-8 -8))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON((-8 -8,40 -8,40 40,-8 40,-8 -8))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, ST_PolygonFromText('POLYGON((0 0,30 0,30 8,0 8,0 0))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, ST_PolygonFromText('POLYGON((0 0,30 0,30 8,0 8,0 0))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, ST_PolygonFromText('POLYGON((0 0,30 0,30 8,0 8,0 0))'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON EMPTY'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON EMPTY'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, ST_PolygonFromText('POLYGON EMPTY'))).radius, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0, ST_MPolyFromText('MULTIPOLYGON(((20 0,20 4,24 4,24 0,20 0)),((-9 -9,-9 -5,-5 -5,-5 -9,-9 -9)))'))).center, 9);
SELECT ST_AsText((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0, ST_MPolyFromText('MULTIPOLYGON(((20 0,20 4,24 4,24 0,20 0)),((-9 -9,-9 -5,-5 -5,-5 -9,-9 -9)))'))).nearest, 9);
SELECT round((ST_LargestEmptyCircle(ST_MPointFromText('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0, ST_MPolyFromText('MULTIPOLYGON(((20 0,20 4,24 4,24 0,20 0)),((-9 -9,-9 -5,-5 -5,-5 -9,-9 -9)))'))).radius, 9);
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.8));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 1));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 2));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', -0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.8, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 1, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5, true));
SELECT ST_AsText(ST_SimplifyPolygonHull('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)))', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))', 0.5, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))', 0.5, false));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON EMPTY', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('MULTIPOLYGON EMPTY', 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull(NULL, 0.5));
SELECT ST_AsText(ST_SimplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', NULL));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POINT(1 2)', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOINT((1 1),(2 2))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOINT((1 1))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POINT EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOINT EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTILINESTRING EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOLYGON EMPTY', 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 0));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 100));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 100));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))', 100));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))', 100));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING(0 0,5 1,10 0,5 -1,0 0)', 100));
SELECT ST_AsText(ST_SimplifyPreserveTopology('MULTILINESTRING((0 0,5 3,10 0),(4 1,5 2,6 1))', 5));
SELECT ST_AsText(ST_SimplifyPreserveTopology('POLYGON((0 0,5 6,10 0,5 -6,0 0),(4 0,5 5,6 0,5 -5,4 0))', 2));
SELECT ST_AsText(ST_SimplifyPreserveTopology(NULL, 1));
SELECT ST_AsText(ST_SimplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', NULL));

-- The queries of ClickHouse only: the data types, arguments that are not constants, NULLs, errors.
SELECT toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0)), toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, 0)), toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, 1)), toTypeName(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), toTypeName(delaunayTriangles(readWKT('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), CAST(0 AS Nullable(Float64))));
SELECT toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0)), toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, readWKTPolygon('POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'))), toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))')), toTypeName(voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), toTypeName(voronoiPolygons(readWKT('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')));
SELECT toTypeName(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), toTypeName(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0)), toTypeName(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, readWKTPolygon('POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'))), toTypeName(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))')), toTypeName(voronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), toTypeName(voronoiLines(readWKT('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')));
SELECT toTypeName(triangulatePolygon(readWKTPolygon('POLYGON((0 0,6 1,7 5,2 6,0 0))'))), toTypeName(triangulatePolygon(CAST([(0, 0), (6, 1), (7, 5), (2, 6), (0, 0)] AS Ring))), toTypeName(triangulatePolygon(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'))), toTypeName(triangulatePolygon('POLYGON((0 0,6 1,7 5,2 6,0 0))')), toTypeName(triangulatePolygon(readWKT('POLYGON((0 0,6 1,7 5,2 6,0 0))')));
SELECT toTypeName(concaveHull(readWKTMultiPoint('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))'), 0.5)), toTypeName(concaveHull(readWKTMultiPoint('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))'), 0.5, true)), toTypeName(concaveHull(readWKTPolygon('POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))'), 0.5)), toTypeName(concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0.5));
SELECT toTypeName(maximumInscribedCircle(readWKTPolygon('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'))), toTypeName(maximumInscribedCircle(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring))), toTypeName(maximumInscribedCircle('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))')), toTypeName(maximumInscribedCircle(readWKT('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'))) SETTINGS print_pretty_type_names = 0;
SELECT toTypeName(largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'))), toTypeName(largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5)), toTypeName(largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, readWKTPolygon('POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'))), toTypeName(largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), 0.5, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))')), toTypeName(largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))')), toTypeName(largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(16 0),(16 16),(0 16))'), CAST(0.5 AS Nullable(Float64)))) SETTINGS print_pretty_type_names = 0;
SELECT toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'), 0.5)), toTypeName(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0.5)), toTypeName(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0.5, false)), toTypeName(simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5)), toTypeName(simplifyPolygonHull(readWKT('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'), 0.5)), toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'), CAST(0.5 AS Nullable(Float64))));
SELECT toTypeName(delaunayTriangles(CAST((1, 2) AS Point))), asText(delaunayTriangles(CAST((1, 2) AS Point)), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), asText(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), 9);
SELECT toTypeName(delaunayTriangles(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'))), asText(delaunayTriangles(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)')), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'))), asText(delaunayTriangles(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))')), 9);
SELECT toTypeName(delaunayTriangles(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring))), asText(delaunayTriangles(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring)), 9);
SELECT toTypeName(delaunayTriangles(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'))), asText(delaunayTriangles(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))')), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'))), asText(delaunayTriangles(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))')), 9);
SELECT toTypeName(delaunayTriangles(CAST((1, 2) AS Point), 0.5)), asText(delaunayTriangles(CAST((1, 2) AS Point), 0.5), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0.5)), asText(delaunayTriangles(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0.5), 9);
SELECT toTypeName(delaunayTriangles(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0.5)), asText(delaunayTriangles(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0.5), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0.5)), asText(delaunayTriangles(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0.5), 9);
SELECT toTypeName(delaunayTriangles(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0.5)), asText(delaunayTriangles(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0.5), 9);
SELECT toTypeName(delaunayTriangles(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0.5)), asText(delaunayTriangles(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0.5), 9);
SELECT toTypeName(delaunayTriangles(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0.5)), asText(delaunayTriangles(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0.5), 9);
SELECT toTypeName(voronoiPolygons(CAST((1, 2) AS Point))), asText(voronoiPolygons(CAST((1, 2) AS Point)), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), asText(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), 9);
SELECT toTypeName(voronoiPolygons(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'))), asText(voronoiPolygons(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'))), asText(voronoiPolygons(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))')), 9);
SELECT toTypeName(voronoiPolygons(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring))), asText(voronoiPolygons(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring)), 9);
SELECT toTypeName(voronoiPolygons(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'))), asText(voronoiPolygons(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))')), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'))), asText(voronoiPolygons(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))')), 9);
SELECT toTypeName(voronoiLines(CAST((1, 2) AS Point))), asText(voronoiLines(CAST((1, 2) AS Point)), 9);
SELECT toTypeName(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))), asText(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))')), 9);
SELECT toTypeName(voronoiLines(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'))), asText(voronoiLines(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)')), 9);
SELECT toTypeName(voronoiLines(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'))), asText(voronoiLines(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))')), 9);
SELECT toTypeName(voronoiLines(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring))), asText(voronoiLines(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring)), 9);
SELECT toTypeName(voronoiLines(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'))), asText(voronoiLines(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))')), 9);
SELECT toTypeName(voronoiLines(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'))), asText(voronoiLines(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))')), 9);
SELECT toTypeName(voronoiPolygons(CAST((1, 2) AS Point), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(CAST((1, 2) AS Point), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(voronoiPolygons(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0, readWKTPoint('POINT(40 40)'))), asText(voronoiPolygons(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0, readWKTPoint('POINT(40 40)')), 9);
SELECT toTypeName(simplifyPreserveTopology(CAST((1, 2) AS Point), 1)), asText(simplifyPreserveTopology(CAST((1, 2) AS Point), 1));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 1)), asText(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 1));
SELECT toTypeName(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 1)), asText(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 1));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 1)), asText(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 1));
SELECT toTypeName(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 1)), asText(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 1));
SELECT toTypeName(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 1)), asText(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 1));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 1)), asText(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 1));
SELECT toTypeName(simplifyPreserveTopology(CAST((1, 2) AS Point), 100)), asText(simplifyPreserveTopology(CAST((1, 2) AS Point), 100));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 100)), asText(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 100));
SELECT toTypeName(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 100)), asText(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 100));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 100)), asText(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 100));
SELECT toTypeName(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 100)), asText(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 100));
SELECT toTypeName(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 100)), asText(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 100));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 100)), asText(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 100));
SELECT toTypeName(simplifyPreserveTopology(CAST((1, 2) AS Point), 0)), asText(simplifyPreserveTopology(CAST((1, 2) AS Point), 0));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0)), asText(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0));
SELECT toTypeName(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0)), asText(simplifyPreserveTopology(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0)), asText(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0));
SELECT toTypeName(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0)), asText(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0));
SELECT toTypeName(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0)), asText(simplifyPreserveTopology(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0));
SELECT toTypeName(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0)), asText(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0));
SELECT toTypeName(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0.5)), asText(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0.5));
SELECT toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0.5)), asText(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0.5));
SELECT toTypeName(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0.5)), asText(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0.5));
SELECT toTypeName(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0.5, false)), asText(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0.5, false));
SELECT toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0.5, false)), asText(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0.5, false));
SELECT toTypeName(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0.5, false)), asText(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0.5, false));
SELECT toTypeName(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 1)), asText(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 1));
SELECT toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 1)), asText(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 1));
SELECT toTypeName(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 1)), asText(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 1));
SELECT toTypeName(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0, true)), asText(simplifyPolygonHull(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring), 0, true));
SELECT toTypeName(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0, true)), asText(simplifyPolygonHull(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0, true));
SELECT toTypeName(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0, true)), asText(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'), 0, true));
SELECT toTypeName(triangulatePolygon(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring))), asText(triangulatePolygon(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring)));
SELECT toTypeName(triangulatePolygon(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'))), asText(triangulatePolygon(readWKTPolygon('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))')));
SELECT toTypeName(triangulatePolygon(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))'))), asText(triangulatePolygon(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)),((20 0,20 10,24 10,25 7,26 10,30 10,30 0,25 2,20 0)))')));
SELECT toTypeName(concaveHull(CAST((1, 2) AS Point), 0.5)), asText(concaveHull(CAST((1, 2) AS Point), 0.5));
SELECT toTypeName(concaveHull(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0.5)), asText(concaveHull(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3),(6 5))'), 0.5));
SELECT toTypeName(concaveHull(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0.5)), asText(concaveHull(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0.5));
SELECT toTypeName(concaveHull(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0.5)), asText(concaveHull(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))'), 0.5));
SELECT toTypeName(concaveHull(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0.5)), asText(concaveHull(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3), (0, 0)] AS Ring), 0.5));
SELECT toTypeName(concaveHull(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0.5)), asText(concaveHull(readWKTPolygon('POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))'), 0.5));
SELECT toTypeName(concaveHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0.5)), asText(concaveHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))'), 0.5));
SELECT asText(simplifyPreserveTopology(readWKTMultiPoint('MULTIPOINT((1 1))'), 1)), asText(simplifyPreserveTopology('MULTIPOINT((1 1))', 1)), asText(simplifyPreserveTopology(readWKT('MULTIPOINT((1 1))'), 1));
SELECT asText(simplifyPreserveTopology(readWKTMultiLineString('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))'), 1)), asText(simplifyPreserveTopology('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))', 1)), asText(simplifyPreserveTopology(readWKT('MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))'), 1));
SELECT asText(simplifyPreserveTopology(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)))'), 1)), asText(simplifyPreserveTopology('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)))', 1)), asText(simplifyPreserveTopology(readWKT('MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)))'), 1));
SELECT asText(simplifyPolygonHull(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)))'), 0.5)), asText(simplifyPolygonHull('MULTIPOLYGON(((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0)))', 0.5));
SELECT asText(simplifyPreserveTopology(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)] AS Ring), 1)), asText(simplifyPreserveTopology(CAST([[(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)]] AS Polygon), 1));
SELECT asText(simplifyPolygonHull(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)] AS Ring), 0.5)), asText(simplifyPolygonHull(CAST([[(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)]] AS Polygon), 0.5));
SELECT asText(triangulatePolygon(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)] AS Ring))), asText(triangulatePolygon(CAST([[(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)]] AS Polygon)));
SELECT asText(concaveHull(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)] AS Ring), 0.5)), asText(concaveHull(CAST([[(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)]] AS Polygon), 0.5));
SELECT asText(circle.center, 9), asText(circle.nearest, 9), round(circle.radius, 9) FROM (SELECT maximumInscribedCircle(CAST([(0, 0), (0, 10), (5, 10.2), (10, 10), (10, 0), (5, 0.3)] AS Ring)) AS circle);
SELECT asText(delaunayTriangles(CAST((nan, nan) AS Point))), asText(delaunayTriangles(CAST([] AS MultiPoint))), asText(delaunayTriangles(CAST([] AS LineString))), asText(delaunayTriangles(CAST([] AS MultiLineString))), asText(delaunayTriangles(CAST([] AS Ring))), asText(delaunayTriangles(CAST([] AS Polygon))), asText(delaunayTriangles(CAST([] AS MultiPolygon)));
SELECT asText(delaunayTriangles(CAST((nan, nan) AS Point), 0, 1)), asText(delaunayTriangles(CAST([] AS MultiPoint), 0, 1)), asText(delaunayTriangles(CAST([] AS LineString), 0, 1)), asText(delaunayTriangles(CAST([] AS MultiLineString), 0, 1)), asText(delaunayTriangles(CAST([] AS Ring), 0, 1)), asText(delaunayTriangles(CAST([] AS Polygon), 0, 1)), asText(delaunayTriangles(CAST([] AS MultiPolygon), 0, 1));
SELECT asText(voronoiPolygons(CAST((nan, nan) AS Point))), asText(voronoiPolygons(CAST([] AS MultiPoint))), asText(voronoiPolygons(CAST([] AS LineString))), asText(voronoiPolygons(CAST([] AS MultiLineString))), asText(voronoiPolygons(CAST([] AS Ring))), asText(voronoiPolygons(CAST([] AS Polygon))), asText(voronoiPolygons(CAST([] AS MultiPolygon)));
SELECT asText(voronoiLines(CAST((nan, nan) AS Point))), asText(voronoiLines(CAST([] AS MultiPoint))), asText(voronoiLines(CAST([] AS LineString))), asText(voronoiLines(CAST([] AS MultiLineString))), asText(voronoiLines(CAST([] AS Ring))), asText(voronoiLines(CAST([] AS Polygon))), asText(voronoiLines(CAST([] AS MultiPolygon)));
SELECT asText(triangulatePolygon(CAST((nan, nan) AS Point))), asText(triangulatePolygon(CAST([] AS MultiPoint))), asText(triangulatePolygon(CAST([] AS LineString))), asText(triangulatePolygon(CAST([] AS MultiLineString))), asText(triangulatePolygon(CAST([] AS Ring))), asText(triangulatePolygon(CAST([] AS Polygon))), asText(triangulatePolygon(CAST([] AS MultiPolygon)));
SELECT asText(concaveHull(CAST((nan, nan) AS Point), 0.5)), asText(concaveHull(CAST([] AS MultiPoint), 0.5)), asText(concaveHull(CAST([] AS LineString), 0.5)), asText(concaveHull(CAST([] AS MultiLineString), 0.5)), asText(concaveHull(CAST([] AS Ring), 0.5)), asText(concaveHull(CAST([] AS Polygon), 0.5)), asText(concaveHull(CAST([] AS MultiPolygon), 0.5));
SELECT asText(simplifyPreserveTopology(CAST((nan, nan) AS Point), 1)), asText(simplifyPreserveTopology(CAST([] AS MultiPoint), 1)), asText(simplifyPreserveTopology(CAST([] AS LineString), 1)), asText(simplifyPreserveTopology(CAST([] AS MultiLineString), 1)), asText(simplifyPreserveTopology(CAST([] AS Ring), 1)), asText(simplifyPreserveTopology(CAST([] AS Polygon), 1)), asText(simplifyPreserveTopology(CAST([] AS MultiPolygon), 1));
SELECT asText(simplifyPolygonHull(CAST([] AS Ring), 0.5)), asText(simplifyPolygonHull(CAST([] AS Polygon), 0.5)), asText(simplifyPolygonHull(CAST([] AS MultiPolygon), 0.5));
SELECT maximumInscribedCircle(CAST((nan, nan) AS Point)), maximumInscribedCircle(CAST([] AS MultiPoint)), maximumInscribedCircle(CAST([] AS LineString)), maximumInscribedCircle(CAST([] AS MultiLineString)), maximumInscribedCircle(CAST([] AS Ring)), maximumInscribedCircle(CAST([] AS Polygon)), maximumInscribedCircle(CAST([] AS MultiPolygon));
SELECT largestEmptyCircle(CAST((nan, nan) AS Point)), largestEmptyCircle(CAST([] AS MultiPoint)), largestEmptyCircle(CAST([] AS LineString)), largestEmptyCircle(CAST([] AS MultiLineString)), largestEmptyCircle(CAST([] AS Ring)), largestEmptyCircle(CAST([] AS Polygon)), largestEmptyCircle(CAST([] AS MultiPolygon));
SELECT maximumInscribedCircle(readWKTPolygon('POLYGON((0 0,0 3,4 0,0 0))')), maximumInscribedCircle('POLYGON((0 0,0 3,4 0,0 0))');
SELECT maximumInscribedCircle(readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))')), maximumInscribedCircle('MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))');
SELECT maximumInscribedCircle(readWKTPoint('POINT(1 1)')), maximumInscribedCircle('POINT(1 1)');
SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))')), largestEmptyCircle('MULTIPOINT((0 0),(6 0),(6 8),(0 8))');
SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1), largestEmptyCircle('MULTIPOINT((0 0),(6 0),(6 8),(0 8))', 1);
SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, readWKTPolygon('POLYGON((0 0,6 0,6 8,0 8,0 0))')), largestEmptyCircle('MULTIPOINT((0 0),(6 0),(6 8),(0 8))', 1, 'POLYGON((0 0,6 0,6 8,0 8,0 0))');
SELECT largestEmptyCircle(readWKTLineString('LINESTRING(0 0,10 0)')), largestEmptyCircle('LINESTRING(0 0,10 0)');
SELECT asText(circle.center, 9), asText(circle.nearest, 9), round(circle.radius, 9), asText(tupleElement(circle, 1), 9), round(tupleElement(circle, 'radius'), 9) FROM (SELECT maximumInscribedCircle(readWKTPolygon('POLYGON((0 0,0 3,4 0,0 0))')) AS circle);
SELECT asText(circle.center, 9), asText(circle.nearest, 9), round(circle.radius, 9), asText(tupleElement(circle, 1), 9), round(tupleElement(circle, 'radius'), 9) FROM (SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, readWKTPolygon('POLYGON((0 0,30 0,30 8,0 8,0 0))')) AS circle);
SELECT asText((maximumInscribedCircle(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring))).center, 9), round((maximumInscribedCircle(CAST([(0, 0), (0, 10), (4, 10), (5, 7), (6, 10), (10, 10), (10, 0), (5, 2), (0, 0)] AS Ring))).radius, 9);
SELECT asText(delaunayTriangles(arrayJoin(['MULTIPOINT((0 0),(4 0),(1 3))', 'MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 'POINT(1 1)', 'LINESTRING(0 0,5 1,2 4,7 6)', 'MULTIPOINT EMPTY', 'POLYGON((0 0,6 1,7 5,2 6,0 0))', 'MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'])));
SELECT asText(delaunayTriangles(materialize('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))'), arrayJoin([0, 0.5, 3])));
SELECT asText(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, number)) FROM numbers(2);
SELECT asText(delaunayTriangles(readWKTMultiPoint(arrayJoin(['MULTIPOINT((0 0),(4 0),(1 3))', 'MULTIPOINT((0 0),(4 0),(1 3),(6 5))']))));
SELECT asText(voronoiPolygons(arrayJoin(['MULTIPOINT((0 0),(4 0),(1 3))', 'MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 'POINT(1 1)', 'LINESTRING(0 0,5 1,2 4,7 6)', 'MULTIPOINT EMPTY', 'POLYGON((0 0,6 1,7 5,2 6,0 0))', 'MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'])), 9);
SELECT asText(voronoiLines(arrayJoin(['MULTIPOINT((0 0),(4 0),(1 3))', 'MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 'POINT(1 1)', 'LINESTRING(0 0,5 1,2 4,7 6)', 'MULTIPOINT EMPTY', 'POLYGON((0 0,6 1,7 5,2 6,0 0))', 'MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))'])), 9);
SELECT asText(voronoiPolygons(materialize('MULTIPOINT((0 0),(4 0),(1 3))'), 0, arrayJoin(['POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))', 'POINT(20 20)', 'POINT(1 1)'])), 9);
SELECT asText(voronoiLines('MULTIPOINT((0 0),(4 0),(1 3))', materialize(0), arrayJoin(['POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))', 'POINT(20 20)', 'POINT(1 1)'])), 9);
SELECT asText(voronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5),(6.2 5.1))', arrayJoin([0, 0.5])), 9);
SELECT asText(triangulatePolygon(arrayJoin(['POLYGON((0 0,0 3,4 3,5 0,0 0))', 'POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))', 'MULTIPOLYGON(((0 0,0 3,4 3,5 0,0 0)),((10 0,10 1,12 0,10 0)))', 'POLYGON EMPTY', 'POINT(1 1)'])));
SELECT asText(triangulatePolygon(readWKTPolygon(arrayJoin(['POLYGON((0 0,0 3,4 3,5 0,0 0))', 'POLYGON((0 0,0 10,10 10,11 0,0 0),(2 2,5 2,3 6,2 2))']))));
SELECT asText(concaveHull('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))', number / 2)) FROM numbers(3);
SELECT asText(concaveHull(materialize('MULTIPOINT((0 0),(10 1),(3 7),(8 9),(5 4),(1 11),(12 6),(6 13),(6 8),(4 1))'), 0.3, number = 1)) FROM numbers(2);
SELECT asText(concaveHull(arrayJoin(['MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 'MULTIPOINT((3 3),(1 1),(2 2),(0 0))', 'POINT(1 1)', 'LINESTRING EMPTY', 'POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))', 'MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))']), 0.3));
SELECT asText(concaveHull(readWKT(arrayJoin(['MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 'POLYGON((0 0,0 10,4 10,4 4,6 4,6 10,10 10,10 0,0 0))', 'MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((5 0,5 2,7 2,7 0,5 0)),((2 6,2 8,5 8,5 6,2 6)))', 'LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'])), 0.3));
SELECT maximumInscribedCircle(arrayJoin(['POLYGON((0 0,0 3,4 0,0 0))', 'MULTIPOLYGON(((0 0,0 2,2 2,2 0,0 0)),((10 0,10 8,18 8,18 0,10 0)))', 'POINT(1 1)', 'POLYGON EMPTY']));
SELECT maximumInscribedCircle(readWKTPolygon(arrayJoin(['POLYGON((0 0,0 3,4 0,0 0))', 'POLYGON EMPTY'])));
SELECT largestEmptyCircle(arrayJoin(['MULTIPOINT((0 0),(6 0),(6 8),(0 8))', 'POINT(1 1)', 'MULTIPOINT EMPTY', 'LINESTRING(0 0,10 0)']));
SELECT largestEmptyCircle('MULTIPOINT((0 0),(6 0),(6 8),(0 8))', arrayJoin([0, 1, -1]));
SELECT asText(circle.center, 9), asText(circle.nearest, 9), round(circle.radius, 9) FROM (SELECT largestEmptyCircle(readWKTMultiPoint('MULTIPOINT((0 0),(6 0),(6 8),(0 8))'), 1, readWKTPolygon(arrayJoin(['POLYGON((0 0,30 0,30 8,0 8,0 0))', 'POLYGON EMPTY', 'POLYGON((0 0,6 0,6 8,0 8,0 0))']))) AS circle);
SELECT asText(simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', number / 4)) FROM numbers(5);
SELECT asText(simplifyPolygonHull(materialize('POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))'), 0.5, number = 1)) FROM numbers(2);
SELECT asText(simplifyPolygonHull(readWKTPolygon(arrayJoin(['POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 'POLYGON((0 0,0 20,20 20,20 0,0 0),(4 4,10 6,16 4,16 16,10 13,4 16,4 4))', 'POLYGON EMPTY'])), 0.5));
SELECT asText(simplifyPreserveTopology(arrayJoin(['LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 'POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 'POINT(1 2)', 'MULTIPOINT((1 1),(2 2))', 'MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))', 'POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))', 'MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))', 'MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))']), 1));
SELECT asText(simplifyPreserveTopology(readWKT(arrayJoin(['LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 'POLYGON((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0))', 'POINT(1 2)', 'MULTIPOINT((1 1),(2 2))', 'MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0),(0 10,5 10.1,10 10))', 'POLYGON((0 0,1 20,21 19,20 -1,0 0),(4 4,10 4.2,16 4,15 16,10 16.1,5 16,4 4))', 'MULTIPOLYGON(((0 0,0 10,5 10.2,10 10,10 0,5 0.3,0 0)),((20 1,21 10,25 10.4,30 10,31 0,25 0.3,20 1)))', 'MULTILINESTRING((0 0,1 0.1,2 0,3 4,4 0))'])), 1));
SELECT asText(simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', arrayJoin([0, 0.05, 1, 10])));
SELECT asText(simplifyPreserveTopology(readWKTLineString(arrayJoin(['LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 'LINESTRING(0 0,5 1,10 0,5 -1,0 0)'])), 100));
SELECT asText(delaunayTriangles(CAST(NULL AS Nullable(String)))), asText(delaunayTriangles(CAST(NULL AS Nullable(String)), 0, 1));
SELECT asText(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', CAST(NULL AS Nullable(Float64)))), asText(delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, CAST(NULL AS Nullable(Int64))));
SELECT asText(voronoiPolygons(CAST(NULL AS Nullable(String)))), asText(voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, CAST(NULL AS Nullable(String))));
SELECT asText(voronoiLines(CAST(NULL AS Nullable(String)))), asText(voronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', CAST(NULL AS Nullable(Float64))));
SELECT asText(triangulatePolygon(CAST(NULL AS Nullable(String))));
SELECT asText(concaveHull(CAST(NULL AS Nullable(String)), 0.5)), asText(concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', CAST(NULL AS Nullable(Float64)))), asText(concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0.5, CAST(NULL AS Nullable(Bool))));
SELECT maximumInscribedCircle(CAST(NULL AS Nullable(String))), largestEmptyCircle(CAST(NULL AS Nullable(String))), largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', CAST(NULL AS Nullable(Float64))), largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', 1, CAST(NULL AS Nullable(String)));
SELECT asText(simplifyPolygonHull(CAST(NULL AS Nullable(String)), 0.5)), asText(simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', CAST(NULL AS Nullable(Float64))));
SELECT asText(simplifyPreserveTopology(CAST(NULL AS Nullable(String)), 1)), asText(simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', CAST(NULL AS Nullable(Float64))));
SELECT asText(delaunayTriangles(if(number = 1, NULL, 'MULTIPOINT((0 0),(4 0),(1 3),(6 5))'))) FROM numbers(3);
SELECT asText(simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', if(number = 1, NULL, 1))) FROM numbers(3);
SELECT maximumInscribedCircle(if(number = 1, NULL, 'POLYGON((0 0,0 3,4 0,0 0))')) FROM numbers(3);
SELECT asText(voronoiLines(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(1 3))'), if(number = 1, NULL, 0)), 9) FROM numbers(2);
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 2); -- { serverError BAD_ARGUMENTS }
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 3); -- { serverError BAD_ARGUMENTS }
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, -1); -- { serverError BAD_ARGUMENTS }
SELECT voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', -1); -- { serverError BAD_ARGUMENTS }
SELECT voronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', -1); -- { serverError BAD_ARGUMENTS }
SELECT voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 'POLYGON EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT voronoiLines('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 'POINT EMPTY'); -- { serverError BAD_ARGUMENTS }
SELECT triangulatePolygon('POLYGON((0 0,4 4,4 0,0 4,0 0))'); -- { serverError BAD_ARGUMENTS }
SELECT concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 1.5); -- { serverError BAD_ARGUMENTS }
SELECT concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', -0.1, true); -- { serverError BAD_ARGUMENTS }
SELECT concaveHull('POINT EMPTY', 2); -- { serverError BAD_ARGUMENTS }
SELECT largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', 1, 'LINESTRING(-8 -8,40 40)'); -- { serverError BAD_ARGUMENTS }
SELECT largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', 1, 'POINT(5 5)'); -- { serverError BAD_ARGUMENTS }
SELECT simplifyPolygonHull('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT simplifyPolygonHull('POINT(1 1)', 0.5, false); -- { serverError BAD_ARGUMENTS }
SELECT simplifyPolygonHull(readWKTLineString('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'), 0.5); -- { serverError BAD_ARGUMENTS }
SELECT simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)', -1); -- { serverError BAD_ARGUMENTS }
SELECT delaunayTriangles(CAST([(0, 0), (inf, 1), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT voronoiPolygons(CAST([(0, 0), (nan, 1), (1, 1)] AS MultiPoint)); -- { serverError BAD_ARGUMENTS }
SELECT simplifyPreserveTopology(CAST([(0, 0), (1, -inf), (1, 1)] AS LineString), 1); -- { serverError BAD_ARGUMENTS }
SELECT maximumInscribedCircle(CAST([[(0, 0), (0, inf), (1, 1), (0, 0)]] AS Polygon)); -- { serverError BAD_ARGUMENTS }
SELECT delaunayTriangles('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT concaveHull('POINT(1 1', 0.5); -- { serverError CANNOT_PARSE_TEXT }
SELECT triangulatePolygon('GEOMETRYCOLLECTION(POLYGON((0 0,0 3,4 3,0 0)))'); -- { serverError BAD_ARGUMENTS }
SELECT delaunayTriangles(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT voronoiLines(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT triangulatePolygon('POLYGON((0 0,6 1,7 5,2 6,0 0))', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT maximumInscribedCircle('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', 1, 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT simplifyPreserveTopology('LINESTRING(0 0,1 0.1,2 0,3 4,4 0)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT delaunayTriangles('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT delaunayTriangles(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT voronoiPolygons('MULTIPOINT((0 0),(4 0),(1 3),(6 5))', 0, 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT concaveHull('MULTIPOINT((1 1),(2 2),(3 0),(5 5),(7 1))', 0.5, 'true'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT largestEmptyCircle('MULTIPOINT((0 0),(16 0),(16 16),(0 16))', 'POLYGON((-10 -10,10 -10,10 10,-10 10,-10 -10))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT simplifyPolygonHull('POLYGON((0 0,0 10,4 10,5 7,6 10,10 10,10 0,5 2,0 0))', 0.5, 2.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT simplifyPreserveTopology([1, 2], 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
