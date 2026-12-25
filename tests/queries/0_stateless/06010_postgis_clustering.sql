-- Clustering of geometries, clipping by a box and subdivision, with the behaviour of PostGIS: `clusterDBSCAN`
-- (`ST_ClusterDBSCAN`), `clusterKMeans` (`ST_ClusterKMeans`), `clusterWithin` (`ST_ClusterWithinWin`),
-- `clusterIntersecting` (`ST_ClusterIntersectingWin`), `clipByBox2D` (`ST_ClipByBox2D`), `subdivide` (`ST_Subdivide`).
--
-- The queries of the first part run on PostGIS too (the file with both variants of every query is generated together
-- with this test), and their reference is what PostGIS 3.7 returns. The clustering functions are window functions
-- there and take an array here; the clusters of PostGIS are numbered in the order of their first geometries for the
-- comparison, as they are numbered here. `ST_Subdivide` returns a set of rows there and an array here.
-- The second part is what PostGIS cannot run, or does in another way.

-- `ST_ClusterDBSCAN`: clusters, noise, the distance and the number of neighbours.
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 1.5, 2);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 1.5, 3);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 1.5, 1);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 1.5, 0);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 0.5, 2);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 100, 2);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 10)', 'POINT(50 50)'], 100, 7);
-- Border geometries: not core ones, but within the distance of a core one.
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(2 0)', 'POINT(3 0)', 'POINT(10 0)'], 1, 3);
-- A border geometry between two clusters is in the cluster of the first core geometry of the array near it.
SELECT ST_ClusterDBSCAN(['POINT(3.5 0)', 'POINT(4 0)', 'POINT(4.5 0)', 'POINT(5 0)', 'POINT(2.5 0)', 'POINT(0 0)', 'POINT(0.5 0)', 'POINT(1 0)', 'POINT(1.5 0)'], 1, 4);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(0.5 0)', 'POINT(1 0)', 'POINT(1.5 0)', 'POINT(2.5 0)', 'POINT(3.5 0)', 'POINT(4 0)', 'POINT(4.5 0)', 'POINT(5 0)'], 1, 4);
SELECT ST_ClusterDBSCAN(['POINT(2.5 0)', 'POINT(1.5 0)', 'POINT(3.5 0)', 'POINT(1 0)', 'POINT(4 0)', 'POINT(0.5 0)', 'POINT(4.5 0)', 'POINT(0 0)', 'POINT(5 0)'], 1, 4);
-- The distance 0: the same points.
SELECT ST_ClusterDBSCAN(['POINT(1 1)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(1 1)'], 0, 2);
SELECT ST_ClusterDBSCAN(['POINT(1 1)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(1 1)'], 0, 3);
SELECT ST_ClusterDBSCAN(['POINT(1 1)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(1 1)'], 0, 4);
-- A distance that is exactly `eps` is within it.
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(3 4)', 'POINT(6 8)', 'POINT(20 20)'], 5, 2);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', 'POINT(3 4)', 'POINT(6 8)', 'POINT(20 20)'], 4.99, 2);
-- Geometries of all types: the distance is between the nearest points.
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 1, 2);
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 1, 3);
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 0.4, 2);
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 20, 2);
-- A point inside a polygon is at the distance 0; a point in a hole is not.
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POINT(5 5)', 'POINT(1 1)', 'POINT(20 20)'], 1, 2);
SELECT ST_ClusterDBSCAN(['POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POINT(5 5)', 'POINT(1 1)', 'POINT(20 20)'], 3, 2);
-- Lines that cross.
SELECT ST_ClusterDBSCAN(['LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 0)', 'LINESTRING(20 20,30 30)'], 0, 2);
-- NULL and empty geometries are in no cluster.
SELECT ST_ClusterDBSCAN(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 1.5, 2);
SELECT ST_ClusterDBSCAN(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 1.5, 1);
SELECT ST_ClusterDBSCAN([NULL, 'POINT EMPTY', 'LINESTRING EMPTY'], 1, 1);
-- One geometry.
SELECT ST_ClusterDBSCAN(['POINT(1 1)'], 1, 1);
SELECT ST_ClusterDBSCAN(['POINT(1 1)'], 1, 2);

-- `ST_ClusterWithinWin`.
SELECT ST_ClusterWithinWin(['POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(10 10)', 'POINT(10 11)'], 1.5);
SELECT ST_ClusterWithinWin(['POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(10 10)', 'POINT(10 11)'], 1.4);
SELECT ST_ClusterWithinWin(['POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(10 10)', 'POINT(10 11)'], 100);
SELECT ST_ClusterWithinWin(['POINT(0 0)', 'POINT(1 1)', 'POINT(2 2)', 'POINT(10 10)', 'POINT(10 11)'], 0);
-- The clusters are numbered in the order of their first geometries.
SELECT ST_ClusterWithinWin(['POINT(10 10)', 'POINT(0 0)', 'POINT(10 11)', 'POINT(1 0)', 'POINT(30 30)', 'POINT(0 1)'], 1);
-- The distance 0: geometries that touch, the same points.
SELECT ST_ClusterWithinWin(['POLYGON((0 0,0 1,1 1,1 0,0 0))', 'POLYGON((1 1,1 2,2 2,2 1,1 1))', 'POINT(5 5)', 'POINT(5 5)', 'POINT(5 6)'], 0);
SELECT ST_ClusterWithinWin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'POINT(2.5 1)', 'LINESTRING(5 0,5 5)', 'POINT(5 6)', 'MULTIPOINT((9 9),(3 1))'], 1);
SELECT ST_ClusterWithinWin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 1);
SELECT ST_ClusterWithinWin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 16);
SELECT ST_ClusterWithinWin(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 1.5);
SELECT ST_ClusterWithinWin(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 100);

-- `ST_ClusterIntersectingWin`.
SELECT ST_ClusterIntersectingWin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'POLYGON((1 1,1 3,3 3,3 1,1 1))', 'POLYGON((3 3,3 4,4 4,4 3,3 3))', 'POLYGON((10 10,10 11,11 11,11 10,10 10))']);
SELECT ST_ClusterIntersectingWin(['LINESTRING(0 0,2 2)', 'LINESTRING(0 2,2 0)', 'LINESTRING(5 5,6 6)', 'POINT(1 1)']);
-- A point on the boundary and inside a polygon, a point in a hole, a line through a hole.
SELECT ST_ClusterIntersectingWin(['POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POINT(5 5)', 'POINT(1 1)', 'POINT(20 20)']);
SELECT ST_ClusterIntersectingWin(['POLYGON((0 0,0 10,10 10,10 0,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POINT(0 5)', 'POINT(5 5)', 'LINESTRING(3 3,7 7)', 'LINESTRING(5 5,5 9)', 'POINT(7 7)']);
-- A multi-polygon connects two polygons that are apart.
SELECT ST_ClusterIntersectingWin(['POLYGON((0 0,0 1,1 1,1 0,0 0))', 'POLYGON((10 10,10 11,11 11,11 10,10 10))', 'MULTIPOLYGON(((1 1,1 2,2 2,2 1,1 1)),((9 9,9 10,10 10,10 9,9 9)))', 'POINT(5 5)']);
SELECT ST_ClusterIntersectingWin(['POINT(1 1)', 'POINT(2 2)', 'POINT(1 1)', 'POINT(3 3)', 'POINT(2 2)']);
SELECT ST_ClusterIntersectingWin(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)']);
SELECT ST_ClusterIntersectingWin(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)']);
SELECT ST_ClusterIntersectingWin(['LINESTRING(0 0,10 0)', 'LINESTRING(10 0,10 10)', 'LINESTRING(10 10,0 10)', 'LINESTRING(5 5,6 6)', 'MULTIPOINT((6 6),(20 20))', 'POINT(20 20)']);

-- `ST_ClusterKMeans`: the numbers of the clusters are the ones of PostGIS.
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 1);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 2);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 3);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 4);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 6);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(0 1)', 'POINT(10 10)', 'POINT(11 11)', 'POINT(10 11)'], 0);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 2);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 4);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 5);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 9);
-- The centroids of geometries of all types.
SELECT ST_ClusterKMeans(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 2);
SELECT ST_ClusterKMeans(['POLYGON((0 0,0 2,2 2,2 0,0 0))', 'LINESTRING(2.5 1,5 1)', 'POINT(5.5 1)', 'MULTIPOINT((20 20),(21 21))', 'MULTILINESTRING((21 22,25 25),(40 40,41 41))', 'MULTIPOLYGON(((41 42,41 43,42 43,41 42)),((60 60,60 61,61 61,60 60)))', 'POINT(100 100)'], 3);
-- NULL and empty geometries are in no cluster (PostGIS returns -1 for them).
SELECT ST_ClusterKMeans(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 2);
SELECT ST_ClusterKMeans(['POINT(0 0)', NULL, 'POINT(1 0)', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(50 50)'], 3);
-- Fewer different centroids than clusters.
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 0)', 'POINT(5 0)'], 3);
SELECT ST_ClusterKMeans(['POINT(1 1)', 'POINT(1 1)', 'POINT(1 1)'], 2);
-- With the largest radius of a cluster.
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, 2);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, 100);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, 0);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, -1);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 2, 3);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 2, 0.6);
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(0 1)', 'POINT(1 0)', 'POINT(1 1)', 'POINT(10 0)', 'POINT(10 1)', 'POINT(11 0)', 'POINT(11 1)', 'POINT(0 10)', 'POINT(0 11)', 'POINT(1 10)', 'POINT(1 11)', 'POINT(10 10)', 'POINT(10 11)', 'POINT(11 10)', 'POINT(11 11)', 'POINT(5 5)'], 3, 1);

-- `ST_ClipByBox2D`: points, strictly inside the box.
SELECT ST_AsText(ST_ClipByBox2D('POINT(5 5)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_IsEmpty(ST_ClipByBox2D('POINT(10 5)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_IsEmpty(ST_ClipByBox2D('POINT(20 5)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('MULTIPOINT((1 1),(5 5),(12 7),(2 3))', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('MULTIPOINT((1 1),(12 7))', ST_MakeEnvelope(0, 0, 10, 10)));
-- Lines.
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(2 2,8 8)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(-5 5,15 5)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(-5 5,15 5)', 0, 0, 10, 10));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(5 5,15 15)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(-5 5,5 5,5 15,15 15,15 5,8 5,8 2)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_IsEmpty(ST_ClipByBox2D('LINESTRING(0 0,10 0)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_IsEmpty(ST_ClipByBox2D('LINESTRING(20 20,30 30)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(-5 -5,5 15)', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('MULTILINESTRING((-1 5,11 5),(5 -1,5 11),(20 20,30 30))', ST_MakeEnvelope(1, 1, 9, 9)));
SELECT round(ST_Length(ST_ClipByBox2D('LINESTRING(0 0,3 4,10 12)', ST_MakeEnvelope(1, 1, 9, 9))), 9);
-- Polygons: the rings can start from another point, so the normal form is compared.
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(5, 5, 15, 15))));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', 5, 5, 15, 15)));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(2, 2, 8, 8))));
SELECT ST_AsText(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(-5, -5, 15, 15)));
SELECT ST_IsEmpty(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(20, 20, 30, 30)));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(-5, 3, 15, 6))));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,5 10,10 0,0 0))', ST_MakeEnvelope(0, 2, 10, 6))));
SELECT round(ST_Area(ST_ClipByBox2D('POLYGON((0 0,5 10,10 0,0 0))', ST_MakeEnvelope(0, 2, 10, 6))), 9);
SELECT ST_GeometryType(ST_ClipByBox2D('POLYGON((0 0,5 10,10 0,0 0))', ST_MakeEnvelope(0, 2, 10, 6)));
-- A polygon that the box divides.
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,3 10,3 3,7 3,7 10,10 10,10 0,0 0))', ST_MakeEnvelope(-1, 5, 11, 11))));
SELECT ST_GeometryType(ST_ClipByBox2D('POLYGON((0 0,0 10,3 10,3 3,7 3,7 10,10 10,10 0,0 0))', ST_MakeEnvelope(-1, 5, 11, 11)));
SELECT round(ST_Area(ST_ClipByBox2D('POLYGON((0 0,0 10,3 10,3 3,7 3,7 10,10 10,10 0,0 0))', ST_MakeEnvelope(-1, 5, 11, 11))), 9);
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,3 10,3 3,7 3,7 10,10 10,10 0,0 0))', ST_MakeEnvelope(-1, -1, 11, 5))));
-- A hole: inside the box, and cut by the box.
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', ST_MakeEnvelope(1, 1, 9, 9))));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', ST_MakeEnvelope(5, -1, 11, 11))));
SELECT round(ST_Area(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', ST_MakeEnvelope(5, -1, 11, 11))), 9);
SELECT ST_IsValid(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', ST_MakeEnvelope(5, -1, 11, 11)));
SELECT ST_IsEmpty(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', ST_MakeEnvelope(4.5, 4.5, 5.5, 5.5)));
SELECT ST_AsText(ST_Normalize(ST_ClipByBox2D('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0)),((6 6,6 12,12 12,12 6,6 6)),((20 20,20 21,21 21,20 20)))', ST_MakeEnvelope(1, 1, 9, 9))));
SELECT round(ST_Area(ST_ClipByBox2D('MULTIPOLYGON(((0 0,0 4,4 4,4 0,0 0)),((6 6,6 12,12 12,12 6,6 6)),((20 20,20 21,21 21,20 20)))', ST_MakeEnvelope(1, 1, 9, 9))), 9);
-- A box without width or height: NULL, unless the geometry is apart from it.
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', ST_MakeEnvelope(2, 2, 2, 5)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', ST_MakeEnvelope(2, 2, 5, 2)));
SELECT ST_AsText(ST_ClipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0))', ST_MakeEnvelope(5, 5, 5, 5)));
-- An empty geometry and NULL.
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING EMPTY', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('POLYGON EMPTY', ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D(NULL, ST_MakeEnvelope(0, 0, 10, 10)));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', NULL));
-- The box of a geometry of any type.
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', ST_GeomFromText('LINESTRING(2 5,6 3)')));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', ST_GeomFromText('MULTIPOINT((7 1),(3 4),(5 9))')));
SELECT ST_AsText(ST_ClipByBox2D('LINESTRING(0 0,10 10)', ST_GeomFromText('POINT(3 3)')));

-- `ST_Subdivide`: lines and multi-points give the same pieces in the same order.
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,10 1,20 0,30 1,40 0,50 1,60 0,70 1,80 0,90 1,100 0)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,10 1,20 0,30 1,40 0,50 1,60 0,70 1,80 0,90 1,100 0)', 6));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,10 1,20 0,30 1,40 0,50 1,60 0,70 1,80 0,90 1,100 0)', 11));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,10 1,20 0,30 1,40 0,50 1,60 0,70 1,80 0,90 1,100 0)'));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 10,0 20,1 30,0 40,1 50,0 60,1 70)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('MULTILINESTRING((0 0,1 1),(2 2,3 5,4 4,5 7,6 6,7 9))', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('MULTIPOINT((0 0),(1 5),(2 1),(3 7),(4 2),(5 8),(6 3),(7 9),(8 4),(9 6),(10 0),(11 5))', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('MULTIPOINT((0 0),(1 5),(2 1))', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('POINT(1 2)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('POINT(1 2)'));
-- The points of a piece that are on the segment between their neighbours are removed (not if nothing is divided).
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9)', 6));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9)', 10));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 0,2 0,3 1,4 3,5 6,6 10,7 15)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(0 0,1 0,2 0,3 1,4 3,5 6,6 10,7 15)', 8));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('MULTILINESTRING((0 0,1 1,2 2,3 3),(0 5,1 5,2 5,3 5,4 5,5 5,6 5))', 5));
SELECT length(ST_Subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9,10 10,11 11,12 12,13 13,14 14,15 15,16 16,17 17,18 18,19 19)', 5));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Length(p), ST_Subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9,10 10,11 11,12 12,13 13,14 14,15 15,16 16,17 17,18 18,19 19)', 5))), 9);
-- A closed line: its pieces at its first point are one piece.
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(5 0,10 0,10 10,0 10,0 0,2 0,5 0)', 5));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('LINESTRING(5 1,9 3,10 10,0 10,0 0,2 1,5 1)', 5));
-- Polygons: the pieces in the normal form, their number, their area, their size.
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))', 5)));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))', 6)));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))', 7));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))'));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Area(p), ST_Subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 5))), 9);
SELECT arrayReduce('min', arrayMap(p -> ST_IsValid(p), ST_Subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 5)));
SELECT arrayReduce('max', arrayMap(p -> ST_NPoints(p), ST_Subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 5))) <= 5;
SELECT length(ST_Subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 8));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Area(p), ST_Subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 8))), 9);
SELECT length(ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 5));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Area(p), ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 5))), 9);
SELECT arrayReduce('min', arrayMap(p -> ST_IsValid(p), ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 5)));
SELECT arrayReduce('max', arrayMap(p -> ST_NPoints(p), ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 5))) <= 5;
SELECT length(ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 9));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Area(p), ST_Subdivide('POLYGON((3 0,0 3,0 7,3 10,7 10,10 7,10 3,7 0,3 0),(4 3,6 3,7 4,7 6,6 7,4 7,3 6,3 4,4 3))', 9))), 9);
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('MULTIPOLYGON(((0 0,0 4,2 4,2 2,4 2,4 0,0 0)),((10 10,10 11,11 11,10 10)))', 5)));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('MULTIPOLYGON(((0 0,0 4,2 4,2 2,4 2,4 0,0 0)),((10 10,10 11,11 11,10 10)))'));
-- The vertices of a piece that are on the segment between their neighbours are removed, but not the first point of a ring.
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 0,0 5,0 10,5 10,10 10,10 5,10 0,5 0,0 0))', 5)));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 0,0 5,0 10,5 10,10 10,10 5,10 0,5 0,0 0))', 8)));
SELECT arrayMap(p -> ST_AsText(p), ST_Subdivide('POLYGON((0 0,0 5,0 10,5 10,10 10,10 5,10 0,5 0,0 0))', 9));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 0,0 2,0 4,0 6,0 8,0 10,10 10,10 0,8 0,6 0,4 0,2 0,0 0))', 5)));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((2 0,0 0,0 10,10 10,10 0,8 0,6 0,5 0,4 0,2 0))', 5)));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((2 0,0 0,0 10,10 10,10 0,8 0,6 0,5 0,4 0,2 0))', 6)));
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('POLYGON((0 7,0 10,10 10,10 0,0 0,0 2,0 4,0 7))', 5)));
SELECT length(ST_Subdivide('POLYGON((0 0,0 10,10 10,10 0,0 0),(3 4,3 3,7 3,7 4,7 6,7 7,3 7,3 6,3 4))', 6));
SELECT round(arrayReduce('sum', arrayMap(p -> ST_Area(p), ST_Subdivide('POLYGON((0 0,0 10,10 10,10 0,0 0),(3 4,3 3,7 3,7 4,7 6,7 7,3 7,3 6,3 4))', 6))), 9);
SELECT arraySort(arrayMap(p -> ST_AsText(ST_Normalize(p)), ST_Subdivide('MULTIPOLYGON(((0 0,0 1,0 2,1 2,2 2,2 1,2 0,1 0,0 0)),((5 5,5 6,6 6,5 5)))', 5)));
-- An empty geometry gives nothing.
SELECT length(ST_Subdivide('POLYGON EMPTY', 5));
SELECT length(ST_Subdivide('LINESTRING EMPTY'));

-- The second part: ClickHouse only.

-- The types of the results.
SELECT toTypeName(clusterDBSCAN(['POINT(0 0)'], 1, 1)), toTypeName(clusterKMeans(['POINT(0 0)'], 1)), toTypeName(clusterKMeans(['POINT(0 0)'], 1, 0.5)), toTypeName(clusterWithin(['POINT(0 0)'], 1)), toTypeName(clusterIntersecting(['POINT(0 0)']));
SELECT toTypeName(clusterDBSCAN([CAST((0, 0) AS Point)], 1, 1)), toTypeName(clusterWithin([readWKT('POINT(0 0)')], 1)), toTypeName(clusterIntersecting([toNullable('POINT(0 0)')])), toTypeName(clusterDBSCAN(['POINT(0 0)'], toNullable(1), 1));
SELECT toTypeName(clipByBox2D('POINT(1 1)', 0, 0, 2, 2)), toTypeName(clipByBox2D(CAST((1, 1) AS Point), 0, 0, 2, 2)), toTypeName(clipByBox2D(readWKT('POINT(1 1)'), 'POLYGON((0 0,0 2,2 2,2 0,0 0))')), toTypeName(clipByBox2D(readWKTPolygon('POLYGON((0 0,0 2,2 2,2 0,0 0))'), CAST((1, 1) AS Point)));
SELECT toTypeName(subdivide('POINT(1 1)')), toTypeName(subdivide(CAST((1, 1) AS Point), 5)), toTypeName(subdivide(readWKT('POINT(1 1)'), 5)), toTypeName(subdivide(toNullable('POINT(1 1)')));

-- Values of the geometry data types and of `Geometry` give what the strings give.
SELECT clusterDBSCAN([CAST((0, 0) AS Point), CAST((1, 0) AS Point), CAST((10, 10) AS Point)], 1.5, 2);
SELECT clusterWithin([(0, 0)::Point, (1, 0)::Point, (10, 10)::Point, (10, 11)::Point], 1);
SELECT clusterIntersecting([readWKTPolygon('POLYGON((0 0,0 2,2 2,2 0,0 0))'), readWKTPolygon('POLYGON((1 1,1 3,3 3,3 1,1 1))'), readWKTPolygon('POLYGON((10 10,10 11,11 11,11 10,10 10))')]);
SELECT clusterWithin([readWKT('POINT(0 0)'), readWKT('LINESTRING(1 0,5 0)'), readWKT('POLYGON((10 10,10 11,11 11,10 10))')], 1);
SELECT clusterKMeans([CAST([(0, 0), (1, 1)] AS LineString), CAST([(10, 10), (11, 11)] AS LineString), CAST([(0, 1), (1, 0)] AS LineString)], 2);
SELECT clusterIntersecting([readWKTMultiPolygon('MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)),((5 5,5 6,6 6,6 5,5 5)))'), readWKTMultiPolygon('MULTIPOLYGON(((6 6,6 7,7 7,7 6,6 6)))'), readWKTMultiPolygon('MULTIPOLYGON(((2 2,2 3,3 3,3 2,2 2)))')]);
-- A `Ring` is a polygon without holes; it is closed if its last point is not the first one.
SELECT clusterIntersecting([CAST([(0, 0), (0, 2), (2, 2), (2, 0)] AS Ring), CAST([(1, 1), (1, 3), (3, 3), (3, 1)] AS Ring), CAST([(5, 5), (5, 6), (6, 6)] AS Ring)]);
SELECT clusterWithin([CAST([(0, 0), (0, 2), (2, 2), (2, 0)] AS Ring), CAST([(1, 3), (0, 3)] AS LineString), CAST((1, 1) AS Point)], 0.5);
SELECT asText(clipByBox2D(readWKTPolygon('POLYGON((0 0,0 10,10 10,10 0,0 0))'), 5, 5, 15, 15));
SELECT asText(clipByBox2D(CAST([(0, 0), (0, 10), (10, 10), (10, 0)] AS Ring), 5, 5, 15, 15));
SELECT asText(clipByBox2D(readWKT('MULTIPOINT((1 1),(5 5),(12 7),(2 3))'), readWKTPolygon('POLYGON((0 0,0 4,4 4,4 0,0 0))')));
SELECT asText(clipByBox2D(CAST([(0, 0), (10, 10)] AS LineString), CAST([(2, 5), (6, 3)] AS LineString)));
SELECT asText(clipByBox2D('LINESTRING(0 0,10 10)', makeBox2D('POINT(6 5)', 'POINT(2 3)'))), asText(clipByBox2D('LINESTRING(0 0,10 10)', envelope('MULTIPOINT((7 1),(3 4),(5 9))')));
SELECT arrayMap(p -> asText(p), subdivide(CAST([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8), (9, 9)] AS LineString), 5));
SELECT arrayMap(p -> asText(p), subdivide(readWKTPolygon('POLYGON((0 0,0 4,2 4,2 2,4 2,4 0,0 0))'), 5));
SELECT arrayMap(p -> asText(p), subdivide(readWKT('MULTIPOINT((0 0),(1 5),(2 1),(3 7),(4 2),(5 8),(6 3))'), 5));

-- The bounds of the box in any order, and infinite ones.
SELECT asText(clipByBox2D('LINESTRING(-5 5,15 5)', 10, 10, 0, 0)), asText(clipByBox2D('LINESTRING(-5 5,15 5)', 0, -inf, 10, inf)), asText(clipByBox2D('LINESTRING(-5 5,15 5)', -inf, -inf, inf, inf));
-- A bound that is NaN: NULL.
SELECT asText(clipByBox2D('LINESTRING(-5 5,15 5)', 0, nan, 10, 10));

-- NULL: an element of the array is in no cluster; an argument that is NULL gives an empty array.
SELECT clusterDBSCAN(['POINT(0 0)', NULL, 'POINT(1 0)'], 1.5, 2), clusterKMeans([NULL, 'POINT(0 0)', 'POINT(9 9)'], 2), clusterWithin(['POINT(0 0)', NULL], 1), clusterIntersecting([NULL, 'POINT(0 0)', NULL, 'POINT(0 0)']);
SELECT clusterDBSCAN(['POINT(0 0)'], NULL, 1), clusterDBSCAN(['POINT(0 0)'], 1, NULL), clusterKMeans(['POINT(0 0)'], NULL), clusterKMeans(['POINT(0 0)'], 1, NULL), clusterWithin(['POINT(0 0)'], NULL), clusterIntersecting(NULL);
SELECT clusterDBSCAN(['POINT(0 0)'], CAST(NULL AS Nullable(Float64)), 1), clusterDBSCAN(['POINT(0 0)'], 1, CAST(NULL AS Nullable(Int32))), clusterKMeans(['POINT(0 0)'], CAST(NULL AS Nullable(Int64))), clusterWithin(['POINT(0 0)'], CAST(NULL AS Nullable(Float64)));
SELECT clusterDBSCAN(['POINT(0 0)', 'POINT(1 0)'], toNullable(1.5), toNullable(2)), clusterKMeans(['POINT(0 0)', 'POINT(1 0)'], toNullable(1));
SELECT asText(clipByBox2D(CAST(NULL AS Nullable(String)), 0, 0, 1, 1)), asText(clipByBox2D('POINT(1 1)', 0, 0, NULL, 2)), asText(clipByBox2D('POINT(1 1)', CAST(NULL AS Nullable(String)))), asText(clipByBox2D('POINT(1 1)', 0, 0, toNullable(2), 2));
SELECT subdivide(CAST(NULL AS Nullable(String))), subdivide('POINT(1 1)', NULL), subdivide('POINT(1 1)', CAST(NULL AS Nullable(Int32))), arrayMap(p -> asText(p), subdivide(toNullable('POINT(1 1)'), toNullable(5)));

-- Empty arrays.
SELECT clusterDBSCAN(CAST([] AS Array(String)), 1, 1), clusterKMeans(CAST([] AS Array(String)), 3), clusterWithin(CAST([] AS Array(Nullable(String))), 1), clusterIntersecting(CAST([] AS Array(Point)));

-- `LowCardinality`.
SELECT asText(clipByBox2D(toLowCardinality('LINESTRING(0 0,10 10)'), 2, 2, 5, 5)), asText(clipByBox2D('LINESTRING(0 0,10 10)', toLowCardinality('LINESTRING(2 5,6 3)'))), arrayMap(p -> asText(p), subdivide(toLowCardinality('POINT(1 2)')));

-- Arguments that are not constants.
SELECT clusterDBSCAN(arrayMap(x -> concat('POINT(', toString(x), ' 0)'), range(number + 1)), 1, 2) FROM numbers(4) ORDER BY number;
SELECT clusterWithin(arrayJoin([['POINT(0 0)', 'POINT(1 0)'], ['POINT(0 0)', 'POINT(5 0)', 'POINT(0 0)'], []]), 1);
SELECT clusterWithin(['POINT(0 0)', 'POINT(2 0)', 'POINT(5 0)'], number) FROM numbers(4) ORDER BY number;
SELECT clusterDBSCAN(['POINT(0 0)', 'POINT(1 0)', 'POINT(2 0)', 'POINT(9 0)'], 1, number) FROM numbers(5) ORDER BY number;
SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)'], number) FROM numbers(4) ORDER BY number;
SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 0)', 'POINT(10 0)', 'POINT(11 0)'], 1, number) FROM numbers(3) ORDER BY number;
SELECT clusterIntersecting([concat('POINT(', toString(number), ' 0)'), 'LINESTRING(0 0,1 0)', 'POINT(2 0)']) FROM numbers(4) ORDER BY number;
SELECT asText(clipByBox2D('LINESTRING(0 0,10 10)', number, number, number + 3, number + 3)) FROM numbers(3) ORDER BY number;
SELECT asText(clipByBox2D(arrayJoin(['POINT(1 1)', 'POINT(7 7)', 'LINESTRING(0 0,10 10)', 'POLYGON((4 4,4 6,6 6,6 4,4 4))']), 0, 0, 5, 5));
SELECT asText(clipByBox2D('LINESTRING(0 0,10 10)', arrayJoin(['POINT(1 1)', 'LINESTRING(1 1,3 4)', 'MULTIPOINT((9 9),(5 6))'])));
SELECT length(subdivide('LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5,6 6,7 7,8 8,9 9)', number + 5)) FROM numbers(6) ORDER BY number;
SELECT arrayMap(p -> asText(p), subdivide(arrayJoin(['POINT(1 2)', 'LINESTRING(0 0,1 1,2 2,3 3,4 4,5 5)', 'POLYGON EMPTY']), 5));
-- A column of `Geometry` with a different type in each row, and a NULL.
SELECT asText(clipByBox2D(g, 0, 0, 5, 5)) FROM (SELECT arrayJoin([readWKT('POINT(1 1)'), readWKT('LINESTRING(0 0,10 10)'), readWKT('POLYGON((4 4,4 6,6 6,6 4,4 4))'), NULL]) AS g);
SELECT length(subdivide(g, 5)), toTypeName(subdivide(g, 5)) FROM (SELECT arrayJoin([readWKT('POINT(1 1)'), readWKT('LINESTRING(0 0,10 10)'), readWKT('POLYGON((4 4,4 6,6 6,6 4,4 4))'), NULL]) AS g);
SELECT clusterIntersecting(groupArray(g)), clusterKMeans(groupArray(g), 1) FROM (SELECT arrayJoin([readWKT('POINT(1 1)'), readWKT('LINESTRING(0 0,10 10)'), readWKT('POLYGON((4 4,4 6,6 6,6 4,4 4))'), NULL]) AS g);

-- The names of PostGIS in any letter case.
SELECT st_clusterdbscan(['POINT(0 0)', 'POINT(1 0)'], 1, 1), ST_CLUSTERKMEANS(['POINT(0 0)', 'POINT(1 0)'], 1), st_clusterwithinwin(['POINT(0 0)', 'POINT(1 0)'], 1), St_ClusterIntersectingWin(['POINT(0 0)', 'POINT(1 0)']), asText(st_clipbybox2d('POINT(1 1)', 0, 0, 2, 2)), length(ST_SUBDIVIDE('POINT(1 1)'));

-- Where the functions differ from PostGIS.
-- An empty geometry is in no cluster: PostGIS gives it a cluster of its own if one geometry is enough for a cluster,
-- and `ST_ClusterKMeans` returns -1 for it.
SELECT clusterDBSCAN(['POINT(0 0)', 'POINT EMPTY', 'POINT(5 5)'], 1, 1), clusterWithin(['POINT EMPTY', 'POINT(0 0)'], 1), clusterIntersecting(['LINESTRING EMPTY', 'POINT(0 0)', 'POLYGON EMPTY']), clusterKMeans(['POINT(0 0)', 'MULTIPOINT EMPTY'], 1);
-- If nothing is inside the box, the result is the empty geometry of the type of the argument.
SELECT asText(clipByBox2D('POINT(10 5)', 0, 0, 10, 10)), asText(clipByBox2D('LINESTRING(0 0,10 0)', 0, 0, 10, 10)), asText(clipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(4 4,6 4,6 6,4 6,4 4))', 4.5, 4.5, 5.5, 5.5)), asText(clipByBox2D('MULTIPOINT((0 0),(20 20))', 1, 1, 9, 9));
-- A hole that touches the box in two points divides the polygon: the result is valid.
SELECT asText(clipByBox2D('POLYGON((0 0,0 10,10 10,10 0,0 0),(2 5,5 8,8 5,5 2,2 5))', 2, 2, 8, 8));
-- A multi-point whose points all coincide; points on the dividing line go to one piece.
SELECT arrayMap(p -> asText(p), subdivide('MULTIPOINT((1 1),(1 1),(1 1),(1 1),(1 1),(1 1))', 5)), arrayMap(p -> asText(p), subdivide('MULTIPOINT((0 0),(1 0),(2 0),(2 1),(2 2),(3 0),(4 0))', 5));
-- A line that crosses itself is not cut where it crosses itself.
SELECT arrayMap(p -> asText(p), subdivide('LINESTRING(0 0,4 4,8 0,8 4,4 0,0 4,0 2)', 5));
-- Neither is a line that goes back along itself.
SELECT arrayMap(p -> asText(p), subdivide('LINESTRING(0 0,5 0,3 0,3 1,4 5,5 2,7 7,8 3,9 9)', 5));
-- PostGIS keeps the first point of a ring of a half, which is a vertex on the dividing line here (10 pieces there).
SELECT length(subdivide('POLYGON((0 0,0 8,1 8,1 7,2 7,2 6,3 6,3 5,4 5,4 4,5 4,5 3,6 3,6 2,7 2,7 1,8 1,8 0,0 0))', 5));
-- If a point is on the segment between its neighbours is decided exactly: PostGIS calculates it in floating point
-- and keeps the point (0.1 0.3) here.
SELECT arrayMap(p -> asText(p), subdivide('LINESTRING(0 0,0.1 0.3,0.2 0.6,5 0,6 3,7 0,8 3,9 0)', 5));

-- Many geometries: a grid of 10000 points is one cluster; with at least 5 neighbours its corners are noise.
SELECT arrayUniq(clusterWithin(arrayMap(x -> (toFloat64(x % 100), toFloat64(intDiv(x, 100)))::Point, range(10000)), 1) AS clusters), countEqual(clusters, 0);
SELECT arrayUniq(arrayFilter(x -> x IS NOT NULL, clusterDBSCAN(arrayMap(x -> (toFloat64(x % 100), toFloat64(intDiv(x, 100)))::Point, range(10000)), 1, 5) AS clusters)), countEqual(clusters, 0), arrayCount(x -> x IS NULL, clusters);
SELECT arrayUniq(clusterIntersecting(arrayMap(x -> (toFloat64(x % 100), toFloat64(intDiv(x, 100)))::Point, range(10000))));
SELECT arraySort(arrayMap(c -> countEqual(clusterKMeans(arrayMap(x -> (toFloat64(x % 100), toFloat64(intDiv(x, 100)))::Point, range(10000)), 4) AS clusters, c), range(4)));
SELECT length(subdivide(CAST(arrayMap(x -> (toFloat64(x % 100), toFloat64(intDiv(x, 100))), range(10000)) AS LineString), 100));

-- Exceptions of the functions.
SELECT clusterDBSCAN(['POINT(0 0)'], -1, 1); -- { serverError BAD_ARGUMENTS }
SELECT clusterDBSCAN(['POINT(0 0)'], 1, -1); -- { serverError BAD_ARGUMENTS }
SELECT clusterWithin(['POINT(0 0)'], -0.5); -- { serverError BAD_ARGUMENTS }
SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 1)'], 3); -- { serverError BAD_ARGUMENTS }
SELECT clusterKMeans(['POINT(0 0)', 'POINT(1 1)'], 3, 1); -- { serverError BAD_ARGUMENTS }
SELECT subdivide('LINESTRING(0 0,1 1)', 4); -- { serverError BAD_ARGUMENTS }
SELECT subdivide('LINESTRING(0 0,1 1)', -1); -- { serverError BAD_ARGUMENTS }
SELECT clusterDBSCAN(['POINT(0 0)'], materialize(-1), 1); -- { serverError BAD_ARGUMENTS }

-- Exceptions for the arguments.
SELECT clusterIntersecting(['POINT(0 0)', 'GEOMETRYCOLLECTION(POINT(1 1))']); -- { serverError BAD_ARGUMENTS }
SELECT clipByBox2D('GEOMETRYCOLLECTION(POINT(1 1))', 0, 0, 2, 2); -- { serverError BAD_ARGUMENTS }
SELECT clusterWithin([CAST([(0, 0), (inf, 1)] AS LineString)], 1); -- { serverError BAD_ARGUMENTS }
SELECT clipByBox2D(CAST([(0, 0), (nan, 1)] AS LineString), 0, 0, 2, 2); -- { serverError BAD_ARGUMENTS }
SELECT subdivide(CAST([(0, 0), (1, inf)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT clusterDBSCAN(['POINT(0 0)', 'not a geometry'], 1, 1); -- { serverError CANNOT_PARSE_TEXT }
SELECT clipByBox2D('not a geometry', 0, 0, 2, 2); -- { serverError CANNOT_PARSE_TEXT }
SELECT subdivide('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT clusterDBSCAN('POINT(0 0)', 1, 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterDBSCAN(['POINT(0 0)'], 1, 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterDBSCAN(['POINT(0 0)'], 'a', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterKMeans(['POINT(0 0)'], 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterIntersecting([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterIntersecting('POINT(0 0)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clipByBox2D('POINT(1 1)', 0, 0, 1, 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clipByBox2D('POINT(1 1)', 5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT subdivide('POINT(1 1)', 5.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT subdivide(['POINT(1 1)']); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT clusterDBSCAN(['POINT(0 0)'], 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT clusterKMeans(['POINT(0 0)']); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT clusterWithin(['POINT(0 0)']); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT clusterIntersecting(['POINT(0 0)'], 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT clipByBox2D('POINT(1 1)', 0, 0, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT clipByBox2D('POINT(1 1)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT subdivide('POINT(1 1)', 5, 0.1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
