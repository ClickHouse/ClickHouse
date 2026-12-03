-- The measures of geometries in the plane: centroids, the nearest and the farthest points, distances between geometries,
-- positions along lines, directions, the smallest circle around a geometry.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7.

-- The centroid and a point on the surface: every type, degenerate and empty geometries.
SELECT ST_AsText(ST_Centroid('POINT(1 2)'), 9);
SELECT ST_AsText(ST_Centroid('MULTIPOINT((0 0),(10 0),(5 6))'), 9);
SELECT ST_AsText(ST_Centroid('LINESTRING(0 0,10 0,10 10)'), 9);
SELECT ST_AsText(ST_Centroid('MULTILINESTRING((0 0,10 0),(20 0,20 30))'), 9);
SELECT ST_AsText(ST_Centroid('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 9);
SELECT ST_AsText(ST_Centroid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,1 4,4 4,4 1,1 1))'), 9);
SELECT ST_AsText(ST_Centroid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 0,12 0,12 6,10 6,10 0)))'), 9);
SELECT ST_AsText(ST_Centroid('POLYGON((0 0,5 0,10 0,0 0))'), 9);
SELECT ST_AsText(ST_Centroid('LINESTRING(3 3,3 3)'), 9);
SELECT ST_AsText(ST_Centroid('POINT EMPTY'), 9);
SELECT ST_AsText(ST_Centroid('LINESTRING EMPTY'), 9);
SELECT ST_AsText(ST_Centroid('POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_Centroid('MULTIPOLYGON EMPTY'), 9);
SELECT ST_AsText(ST_PointOnSurface('POINT(1 2)'), 9);
SELECT ST_AsText(ST_PointOnSurface('MULTIPOINT((0 0),(10 0),(5 6))'), 9);
SELECT ST_AsText(ST_PointOnSurface('LINESTRING(0 0,10 0,10 10)'), 9);
SELECT ST_AsText(ST_PointOnSurface('MULTILINESTRING((0 0,10 0),(20 0,20 30))'), 9);
SELECT ST_AsText(ST_PointOnSurface('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 9);
SELECT ST_AsText(ST_PointOnSurface('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,1 4,4 4,4 1,1 1))'), 9);
SELECT ST_AsText(ST_PointOnSurface('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 0,12 0,12 6,10 6,10 0)))'), 9);
SELECT ST_AsText(ST_PointOnSurface('POLYGON((0 0,5 0,10 0,0 0))'), 9);
SELECT ST_AsText(ST_PointOnSurface('LINESTRING(3 3,3 3)'), 9);
SELECT ST_AsText(ST_PointOnSurface('POINT EMPTY'), 9);
SELECT ST_AsText(ST_PointOnSurface('LINESTRING EMPTY'), 9);
SELECT ST_AsText(ST_PointOnSurface('POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_PointOnSurface('MULTIPOLYGON EMPTY'), 9);

-- The nearest and the farthest points of two geometries.
SELECT round(ST_Distance('POINT(0 0)', 'POINT(3 4)'), 9);
SELECT round(ST_Distance('POINT(3 4)', 'LINESTRING(0 0,10 0)'), 9);
SELECT round(ST_Distance('LINESTRING(0 0,10 0)', 'POINT(3 4)'), 9);
SELECT round(ST_Distance('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_Distance('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 9);
SELECT round(ST_Distance('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_Distance('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)'), 9);
SELECT round(ST_Distance('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)'), 9);
SELECT round(ST_Distance('LINESTRING(-5 4,15 7)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_Distance('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_Distance('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'), 9);
SELECT round(ST_Distance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((2 2,4 2,4 4,2 4,2 2))'), 9);
SELECT round(ST_Distance('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))'), 9);
SELECT round(ST_Distance('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)'), 9);
SELECT round(ST_Distance('POINT EMPTY', 'POINT(1 1)'), 9);
SELECT round(ST_Distance('LINESTRING(0 0,1 1)', 'POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT(0 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT(3 4)', 'LINESTRING(0 0,10 0)'), 9);
SELECT ST_AsText(ST_ClosestPoint('LINESTRING(0 0,10 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ClosestPoint('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)'), 9);
SELECT ST_AsText(ST_ClosestPoint('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)'), 9);
SELECT ST_AsText(ST_ClosestPoint('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ClosestPoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'), 9);
SELECT ST_AsText(ST_ClosestPoint('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))'), 9);
SELECT ST_AsText(ST_ClosestPoint('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)'), 9);
SELECT ST_AsText(ST_ClosestPoint('POINT EMPTY', 'POINT(1 1)'), 9);
SELECT ST_AsText(ST_ClosestPoint('LINESTRING(0 0,1 1)', 'POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT(0 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT(3 4)', 'LINESTRING(0 0,10 0)'), 9);
SELECT ST_AsText(ST_ShortestLine('LINESTRING(0 0,10 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ShortestLine('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)'), 9);
SELECT ST_AsText(ST_ShortestLine('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)'), 9);
SELECT ST_AsText(ST_ShortestLine('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_ShortestLine('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'), 9);
SELECT ST_AsText(ST_ShortestLine('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))'), 9);
SELECT ST_AsText(ST_ShortestLine('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)'), 9);
SELECT ST_AsText(ST_ShortestLine('POINT EMPTY', 'POINT(1 1)'), 9);
SELECT ST_AsText(ST_ShortestLine('LINESTRING(0 0,1 1)', 'POLYGON EMPTY'), 9);
SELECT ST_DWithin('POINT(0 0)', 'POINT(3 4)', 3);
SELECT ST_DWithin('POINT(3 4)', 'LINESTRING(0 0,10 0)', 3);
SELECT ST_DWithin('LINESTRING(0 0,10 0)', 'POINT(3 4)', 3);
SELECT ST_DWithin('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 3);
SELECT ST_DWithin('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 3);
SELECT ST_DWithin('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 3);
SELECT ST_DWithin('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)', 3);
SELECT ST_DWithin('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)', 3);
SELECT ST_DWithin('LINESTRING(-5 4,15 7)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 3);
SELECT ST_DWithin('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 3);
SELECT ST_DWithin('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))', 3);
SELECT ST_DWithin('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((2 2,4 2,4 4,2 4,2 2))', 3);
SELECT ST_DWithin('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))', 3);
SELECT ST_DWithin('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)', 3);
SELECT ST_DWithin('POINT EMPTY', 'POINT(1 1)', 3);
SELECT ST_DWithin('LINESTRING(0 0,1 1)', 'POLYGON EMPTY', 3);
SELECT round(ST_MaxDistance('POINT(0 0)', 'POINT(3 4)'), 9);
SELECT round(ST_MaxDistance('POINT(3 4)', 'LINESTRING(0 0,10 0)'), 9);
SELECT round(ST_MaxDistance('LINESTRING(0 0,10 0)', 'POINT(3 4)'), 9);
SELECT round(ST_MaxDistance('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_MaxDistance('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 9);
SELECT round(ST_MaxDistance('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_MaxDistance('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)'), 9);
SELECT round(ST_MaxDistance('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)'), 9);
SELECT round(ST_MaxDistance('LINESTRING(-5 4,15 7)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_MaxDistance('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT round(ST_MaxDistance('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'), 9);
SELECT round(ST_MaxDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((2 2,4 2,4 4,2 4,2 2))'), 9);
SELECT round(ST_MaxDistance('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))'), 9);
SELECT round(ST_MaxDistance('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)'), 9);
SELECT round(ST_MaxDistance('POINT EMPTY', 'POINT(1 1)'), 9);
SELECT round(ST_MaxDistance('LINESTRING(0 0,1 1)', 'POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(0 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(3 4)', 'LINESTRING(0 0,10 0)'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(0 0,10 0)', 'POINT(3 4)'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(2 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(4 5.5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(15 4)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(0 0,10 10)', 'LINESTRING(0 10,10 2)'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(0 0,10 0)', 'LINESTRING(3 4,7 6)'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(-5 4,15 7)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(12 0,20 8)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), 9);
SELECT ST_AsText(ST_LongestLine('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((6 2,9 0,9 5,6 2))'), 9);
SELECT ST_AsText(ST_LongestLine('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((2 2,4 2,4 4,2 4,2 2))'), 9);
SELECT ST_AsText(ST_LongestLine('MULTIPOINT((0 0),(20 20))', 'MULTILINESTRING((5 0,5 10),(18 18,18 30))'), 9);
SELECT ST_AsText(ST_LongestLine('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))', 'POINT(7 12)'), 9);
SELECT ST_AsText(ST_LongestLine('POINT EMPTY', 'POINT(1 1)'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(0 0,1 1)', 'POLYGON EMPTY'), 9);
SELECT round(ST_MaxDistance('POLYGON((0 0,5 0,4 3,0 3,0 0))'), 9);
SELECT ST_AsText(ST_LongestLine('POLYGON((0 0,5 0,4 3,0 3,0 0))'), 9);
SELECT round(ST_MaxDistance('LINESTRING(0 0,3 1,1 5)'), 9);
SELECT ST_AsText(ST_LongestLine('LINESTRING(0 0,3 1,1 5)'), 9);
SELECT round(ST_MaxDistance('MULTIPOINT((1 1),(2 5),(7 2))'), 9);
SELECT ST_AsText(ST_LongestLine('MULTIPOINT((1 1),(2 5),(7 2))'), 9);
SELECT round(ST_MaxDistance('POINT(1 2)'), 9);
SELECT ST_AsText(ST_LongestLine('POINT(1 2)'), 9);
SELECT round(ST_MaxDistance('POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_LongestLine('POLYGON EMPTY'), 9);

-- Entirely within a distance; a point in a circle.
SELECT ST_DFullyWithin('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 20);
SELECT ST_DFullyWithin('POINT(1 1)', 'LINESTRING(1 5,2 7,1 9,14 12)', 10);
SELECT ST_DFullyWithin('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)', 1);
SELECT ST_DFullyWithin('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(13 5)', 2);
SELECT ST_DFullyWithin('LINESTRING(0 0,10 0)', 'LINESTRING(0 1,10 1)', 2);
SELECT ST_DFullyWithin('LINESTRING(0 0,10 0)', 'LINESTRING(0 1,10 1)', 0.5);
SELECT ST_DFullyWithin('LINESTRING(0 0,10 0)', 'POLYGON((2 -1,8 -1,8 1,2 1,2 -1))', 3);
SELECT ST_DFullyWithin('LINESTRING(0 0,10 0)', 'POLYGON((2 -1,8 -1,8 1,2 1,2 -1))', 0.5);
SELECT ST_DFullyWithin('MULTIPOINT((0 0),(10 0))', 'MULTIPOINT((1 0),(9 1))', 2);
SELECT ST_DFullyWithin('POINT EMPTY', 'POINT(1 1)', 5);
SELECT ST_DFullyWithin('POINT(1 1)', 'LINESTRING EMPTY', 5);
SELECT ST_PointInsideCircle('POINT(1 2)', 0.5, 2, 3);
SELECT ST_PointInsideCircle('POINT(1 2)', 0.5, 2, 0.2);
SELECT ST_PointInsideCircle('POINT(1 2)', 1, 2, 0);
SELECT ST_PointInsideCircle('LINESTRING(0 0,1 1)', 0, 0, 5);
SELECT ST_PointInsideCircle('POINT EMPTY', 0, 0, 5);

-- The Hausdorff and the Frechet distances; the minimum clearance.
SELECT round(ST_HausdorffDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)'), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)', 0.5), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)', 0.3), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)'), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)', 0.5), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)', 0.3), 9);
SELECT round(ST_HausdorffDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)'), 9);
SELECT round(ST_HausdorffDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)', 0.5), 9);
SELECT round(ST_HausdorffDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)', 0.3), 9);
SELECT round(ST_HausdorffDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))'), 9);
SELECT round(ST_HausdorffDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))', 0.5), 9);
SELECT round(ST_HausdorffDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))', 0.3), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY'), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY', 0.5), 9);
SELECT round(ST_HausdorffDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY', 0.3), 9);
SELECT round(ST_HausdorffDistance('POLYGON EMPTY', 'POINT(1 1)'), 9);
SELECT round(ST_HausdorffDistance('POLYGON EMPTY', 'POINT(1 1)', 0.5), 9);
SELECT round(ST_HausdorffDistance('POLYGON EMPTY', 'POINT(1 1)', 0.3), 9);
SELECT round(ST_FrechetDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)'), 9);
SELECT round(ST_FrechetDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)', 0.5), 9);
SELECT round(ST_FrechetDistance('LINESTRING(130 0,0 0,0 150)', 'LINESTRING(10 10,10 150,130 10)', 0.3), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)'), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)', 0.5), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,100 0)', 'LINESTRING(0 0,50 50,100 0)', 0.3), 9);
SELECT round(ST_FrechetDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)'), 9);
SELECT round(ST_FrechetDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)', 0.5), 9);
SELECT round(ST_FrechetDistance('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(5 5)', 0.3), 9);
SELECT round(ST_FrechetDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))'), 9);
SELECT round(ST_FrechetDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))', 0.5), 9);
SELECT round(ST_FrechetDistance('MULTIPOINT((0 0),(10 0))', 'MULTILINESTRING((0 3,10 3),(4 -7,6 -7))', 0.3), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY'), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY', 0.5), 9);
SELECT round(ST_FrechetDistance('LINESTRING(0 0,1 1)', 'POINT EMPTY', 0.3), 9);
SELECT round(ST_FrechetDistance('POLYGON EMPTY', 'POINT(1 1)'), 9);
SELECT round(ST_FrechetDistance('POLYGON EMPTY', 'POINT(1 1)', 0.5), 9);
SELECT round(ST_FrechetDistance('POLYGON EMPTY', 'POINT(1 1)', 0.3), 9);
SELECT round(ST_MinimumClearance('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))'), 9);
SELECT round(ST_MinimumClearance('LINESTRING(0 0,10 0,10 3,2 1)'), 9);
SELECT round(ST_MinimumClearance('MULTIPOINT((0 0),(3 0),(3 0.5),(10 10))'), 9);
SELECT round(ST_MinimumClearance('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((1.25 0,2 0,2 1,1.25 1,1.25 0)))'), 9);
SELECT round(ST_MinimumClearance('POINT(1 1)'), 9);
SELECT round(ST_MinimumClearance('POLYGON EMPTY'), 9);
SELECT ST_AsText(ST_MinimumClearanceLine('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))'), 9);
SELECT ST_AsText(ST_MinimumClearanceLine('LINESTRING(0 0,10 0,10 3,2 1)'), 9);
SELECT ST_AsText(ST_MinimumClearanceLine('POINT(1 1)'), 9);
SELECT ST_AsText(ST_MinimumClearanceLine('POLYGON EMPTY'), 9);

-- Positions along a line.
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', 0), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', 0.25), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', 0.5), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', 0.75), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', 1), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(1 2,4 6,4 12,-4 12)', 0.3), 9);
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING EMPTY', 0.5), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0.25), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0.6), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0.4), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 1), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0.25, false), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 0.25, true), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING(1 2,4 6,4 12,-4 12)', 0.3), 9);
SELECT ST_AsText(ST_LineInterpolatePoints('LINESTRING EMPTY', 0.25), 9);
SELECT round(ST_LineLocatePoint('LINESTRING(0 0,10 0,10 10)', 'POINT(10 4)'), 9);
SELECT round(ST_LineLocatePoint('LINESTRING(0 0,10 0,10 10)', 'POINT(5 3)'), 9);
SELECT round(ST_LineLocatePoint('LINESTRING(0 0,10 0,10 10)', 'POINT(-3 -3)'), 9);
SELECT round(ST_LineLocatePoint('LINESTRING(0 0,10 0,10 10)', 'POINT(20 20)'), 9);
SELECT round(ST_LineLocatePoint('LINESTRING(0 0,10 0,10 10)', 'POINT(12 0)'), 9);
SELECT round(ST_LineLocatePoint('LINESTRING EMPTY', 'POINT(1 1)'), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(0 0,10 0,10 10)', 0.25, 0.75), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(0 0,10 0,10 10)', 0.2, 0.2), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(0 0,10 0,10 10)', 0, 1), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(0 0,10 0,10 10)', 0, 0.5), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(0 0,10 0,10 10)', 0.5, 1), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING(1 2,4 6,4 12,-4 12)', 0.1, 0.9), 9);
SELECT ST_AsText(ST_LineSubstring('MULTILINESTRING((0 0,10 0),(20 0,30 0))', 0.25, 0.75), 9);
SELECT ST_AsText(ST_LineSubstring('MULTILINESTRING((0 0,10 0),(20 0,30 0))', 0.6, 0.9), 9);
SELECT ST_AsText(ST_LineSubstring('LINESTRING EMPTY', 0, 1), 9);

-- Directions.
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(1 1)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(1 0)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(0 -1)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(-1 0)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(0 1)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(-3 7)'), 9);
SELECT round(ST_Azimuth('POINT(0 0)', 'POINT(0 0)'), 9);
SELECT round(ST_Angle('POINT(0 1)', 'POINT(0 0)', 'POINT(1 0)'), 9);
SELECT round(ST_Angle('POINT(1 0)', 'POINT(0 0)', 'POINT(0 1)'), 9);
SELECT round(ST_Angle('POINT(3 1)', 'POINT(1 1)', 'POINT(-2 5)'), 9);
SELECT round(ST_Angle('POINT(0 0)', 'POINT(0 0)', 'POINT(1 1)'), 9);
SELECT round(ST_Angle('POINT(0 0)', 'POINT(0 1)', 'POINT(5 5)', 'POINT(6 5)'), 9);
SELECT round(ST_Angle('POINT(0 0)', 'POINT(2 1)', 'POINT(5 5)', 'POINT(3 9)'), 9);
SELECT round(ST_Angle('POINT(0 0)', 'POINT(2 1)', 'POINT(5 5)', 'POINT(5 5)'), 9);
SELECT round(ST_Angle('LINESTRING(0 0,0 1)', 'LINESTRING(0 0,1 0)'), 9);
SELECT round(ST_Angle('LINESTRING(0 0,1 0)', 'LINESTRING(0 0,1 1)'), 9);
SELECT round(ST_Angle('LINESTRING(1 1,2 5,7 3)', 'LINESTRING(0 0,-4 -1)'), 9);
SELECT round(ST_Angle('LINESTRING(0 0,1 0)', 'POINT(0 0)'), 9);
SELECT round(ST_Angle('LINESTRING(0 0,1 0)', 'LINESTRING EMPTY'), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 5, 0), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 10, pi() / 2), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 10, pi()), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', -10, pi() / 4), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 3, -pi() / 3), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 2.5, 7), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 'POINT(4 5)', 5), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 'POINT(4 5)', -2.5), 9);
SELECT ST_AsText(ST_Project('POINT(4 5)', 'POINT(4 5)', 3), 9);
SELECT ST_AsText(ST_Project('POINT(1 1)', 'POINT(-7 16)', 34), 9);
SELECT ST_AsText(ST_Project('POINT EMPTY', 5, 1), 9);
SELECT ST_AsText(ST_Project('POINT EMPTY', 'POINT(1 1)', 5), 9);

-- The smallest circle around a geometry; the geometric median.
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 1))'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 1))'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 3))'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 3))'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('LINESTRING(1 2,5 5)'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('LINESTRING(1 2,5 5)'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('POLYGON((1 1,7 2,6 9,2 6,1 1))'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('POLYGON((1 1,7 2,6 9,2 6,1 1))'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((1 1),(4 5),(1 9),(-2 5))'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('MULTIPOINT((1 1),(4 5),(1 9),(-2 5))'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('POINT(1 2)'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('POINT(1 2)'), 'radius'), 9);
SELECT ST_AsText(tupleElement(ST_MinimumBoundingRadius('POLYGON EMPTY'), 'center'), 9);
SELECT round(tupleElement(ST_MinimumBoundingRadius('POLYGON EMPTY'), 'radius'), 9);
SELECT ST_AsText(ST_MinimumBoundingCircle('MULTIPOINT((0 0),(4 0),(2 3))', 2), 6);
SELECT ST_AsText(ST_MinimumBoundingCircle('LINESTRING(1 2,5 5)', 2), 6);
SELECT ST_AsText(ST_MinimumBoundingCircle('LINESTRING(1 2,5 5)', 1), 6);
SELECT ST_AsText(ST_MinimumBoundingCircle('POLYGON((1 1,7 2,6 9,2 6,1 1))', 3), 6);
SELECT ST_AsText(ST_MinimumBoundingCircle('POINT(1 2)', 4), 6);
SELECT ST_AsText(ST_MinimumBoundingCircle('POLYGON EMPTY', 4), 6);
SELECT round(ST_MaxDistance(ST_MinimumBoundingCircle('MULTIPOINT((0 0),(4 0),(2 3))')), 9);
SELECT ST_AsText(ST_MinimumBoundingCircle('POINT(1 2)'), 9);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))'), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((0 0),(4 0),(4 4),(0 4))'), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((1 1),(1 1),(5 3),(2 9),(8 8))'), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((3 4))'), 6);
SELECT ST_AsText(ST_GeometricMedian('POINT(1 2)'), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT EMPTY'), 6);
SELECT ST_AsText(ST_GeometricMedian('POINT EMPTY'), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 0.1), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 0.1, 3), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 0.1, 3, false), 6);
SELECT ST_AsText(ST_GeometricMedian('MULTIPOINT((1 1),(1 1),(5 3),(2 9),(8 8))', 1e-9, 200, true), 6);

-- A NULL argument.
SELECT ST_AsText(ST_Centroid(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_PointOnSurface(CAST(NULL AS Nullable(String))));
SELECT ST_Distance(CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_Distance('POINT(1 1)', CAST(NULL AS Nullable(String)));
SELECT ST_AsText(ST_ClosestPoint(CAST(NULL AS Nullable(String)), 'POINT(1 1)'));
SELECT ST_AsText(ST_ShortestLine('POINT(1 1)', CAST(NULL AS Nullable(String))));
SELECT ST_DWithin(CAST(NULL AS Nullable(String)), 'POINT(1 1)', 5);
SELECT ST_DFullyWithin('POINT(1 1)', CAST(NULL AS Nullable(String)), 5);
SELECT ST_MaxDistance(CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_AsText(ST_LongestLine(CAST(NULL AS Nullable(String)), 'POINT(1 1)'));
SELECT ST_PointInsideCircle(CAST(NULL AS Nullable(String)), 0, 0, 5);
SELECT ST_HausdorffDistance(CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_FrechetDistance('POINT(1 1)', CAST(NULL AS Nullable(String)));
SELECT ST_MinimumClearance(CAST(NULL AS Nullable(String)));
SELECT ST_AsText(ST_MinimumClearanceLine(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_LineInterpolatePoint(CAST(NULL AS Nullable(String)), 0.5));
SELECT ST_AsText(ST_LineInterpolatePoints(CAST(NULL AS Nullable(String)), 0.5));
SELECT ST_LineLocatePoint(CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_AsText(ST_LineSubstring(CAST(NULL AS Nullable(String)), 0, 1));
SELECT ST_Azimuth(CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_Angle('POINT(0 0)', CAST(NULL AS Nullable(String)), 'POINT(1 1)');
SELECT ST_AsText(ST_Project(CAST(NULL AS Nullable(String)), 1, 1));
SELECT ST_AsText(ST_MinimumBoundingCircle(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_GeometricMedian(CAST(NULL AS Nullable(String))));

-- A constant and a column: what is built for the constant is kept between the rows. Both orders of the arguments.
WITH 'POLYGON((103 -2,102 13,98 27,92 40,84 53,74 64,62 73,48 81,34 86,19 90,3 91,-13 90,-28 86,-42 81,-56 73,-68 64,-78 53,-86 40,-92 27,-96 13,-97 -2,-96 -17,-92 -31,-86 -44,-78 -57,-68 -68,-56 -77,-42 -85,-28 -90,-13 -94,3 -95,19 -94,34 -90,48 -85,62 -77,74 -68,84 -57,92 -44,98 -31,102 -17,103 -2),(33 2,22 -19,1 -27,-20 -22,-28 1,-19 23,3 31,24 20,33 2))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(c, p)), 6), ' ', sum(ST_DWithin(c, p, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(c, p), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(c, p))), 6), ' ', round(sum(ST_MaxDistance(c, p)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(c, p), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(c, p, 17))) FROM numbers(400);
WITH 'POLYGON((103 -2,102 13,98 27,92 40,84 53,74 64,62 73,48 81,34 86,19 90,3 91,-13 90,-28 86,-42 81,-56 73,-68 64,-78 53,-86 40,-92 27,-96 13,-97 -2,-96 -17,-92 -31,-86 -44,-78 -57,-68 -68,-56 -77,-42 -85,-28 -90,-13 -94,3 -95,19 -94,34 -90,48 -85,62 -77,74 -68,84 -57,92 -44,98 -31,102 -17,103 -2),(33 2,22 -19,1 -27,-20 -22,-28 1,-19 23,3 31,24 20,33 2))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(p, c)), 6), ' ', sum(ST_DWithin(p, c, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(p, c), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(p, c))), 6), ' ', round(sum(ST_MaxDistance(p, c)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(p, c), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(p, c, 138.5))) FROM numbers(400);
WITH 'LINESTRING(-140 -55,-133 22,-126 -16,-119 40,-112 2,-105 -36,-98 20,-91 -18,-84 59,-77 0,-70 -38,-63 39,-56 -20,-49 57,-42 19,-35 -40,-28 37,-21 -1,-14 55,-7 17,0 -21,7 35,14 -3,21 -41,28 15,35 -23,42 54,49 -5,56 -43,63 34,70 -25,77 52,84 14,91 -45,98 32,105 -6,112 50,119 12,126 -26,133 30,140 -8)' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(c, p)), 6), ' ', sum(ST_DWithin(c, p, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(c, p), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(c, p))), 6), ' ', round(sum(ST_MaxDistance(c, p)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(c, p), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(c, p, 15))) FROM numbers(400);
WITH 'LINESTRING(-140 -55,-133 22,-126 -16,-119 40,-112 2,-105 -36,-98 20,-91 -18,-84 59,-77 0,-70 -38,-63 39,-56 -20,-49 57,-42 19,-35 -40,-28 37,-21 -1,-14 55,-7 17,0 -21,7 35,14 -3,21 -41,28 15,35 -23,42 54,49 -5,56 -43,63 34,70 -25,77 52,84 14,91 -45,98 32,105 -6,112 50,119 12,126 -26,133 30,140 -8)' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(p, c)), 6), ' ', sum(ST_DWithin(p, c, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(p, c), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(p, c))), 6), ' ', round(sum(ST_MaxDistance(p, c)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(p, c), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(p, c, 181.1))) FROM numbers(400);
WITH 'POLYGON((-20 -30,40 -10,5 45,-20 -30))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(c, p)), 6), ' ', sum(ST_DWithin(c, p, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(c, p), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(c, p))), 6), ' ', round(sum(ST_MaxDistance(c, p)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(c, p), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(c, p, 24))) FROM numbers(400);
WITH 'POLYGON((-20 -30,40 -10,5 45,-20 -30))' AS c, concat('POINT(', number % 20 * 13 - 125, ' ', intDiv(number, 20) * 11 - 108, ')') AS p SELECT concat(round(sum(ST_Distance(p, c)), 6), ' ', sum(ST_DWithin(p, c, 12.5)), ' ', round(sum(ST_Distance(ST_ClosestPoint(p, c), 'POINT(-300 -200)')), 6), ' ', round(sum(ST_MaxDistance(ST_ShortestLine(p, c))), 6), ' ', round(sum(ST_MaxDistance(p, c)), 6), ' ', round(sum(ST_Distance(ST_LongestLine(p, c), 'POINT(-300 -200)')), 6), ' ', sum(ST_DFullyWithin(p, c, 79))) FROM numbers(400);

-- The queries of ClickHouse only: the data types, arguments that are not constants, errors.

-- The types of the results: of geometry data types, of a String, of Geometry.
SELECT toTypeName(centroidCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(centroidCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(centroidCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(pointOnSurface(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(pointOnSurface('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(pointOnSurface(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(distanceCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'))), toTypeName(distanceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)')), toTypeName(distanceCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)')));
SELECT toTypeName(closestPointCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'))), toTypeName(closestPointCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)')), toTypeName(closestPointCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)')));
SELECT toTypeName(shortestLineCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'))), toTypeName(shortestLineCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)')), toTypeName(shortestLineCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)')));
SELECT toTypeName(maxDistanceCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'))), toTypeName(maxDistanceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)')), toTypeName(maxDistanceCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)')));
SELECT toTypeName(maxDistanceCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(maxDistanceCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(maxDistanceCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(longestLineCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'))), toTypeName(longestLineCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)')), toTypeName(longestLineCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)')));
SELECT toTypeName(longestLineCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(longestLineCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(longestLineCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(dWithinCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'), 3)), toTypeName(dWithinCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)', 3)), toTypeName(dWithinCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)'), 3));
SELECT toTypeName(dFullyWithinCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(3 4)'), 3)), toTypeName(dFullyWithinCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 4)', 3)), toTypeName(dFullyWithinCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POINT(3 4)'), 3));
SELECT toTypeName(pointInsideCircle(readWKTPoint('POINT(3 4)'), 0, 0, 10)), toTypeName(pointInsideCircle('POINT(3 4)', 0, 0, 10)), toTypeName(pointInsideCircle(readWKT('POINT(3 4)'), 0, 0, 10));
SELECT toTypeName(hausdorffDistanceCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(hausdorffDistanceCartesian('LINESTRING(0 0,10 0,10 10)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(hausdorffDistanceCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(hausdorffDistanceCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 0.5)), toTypeName(hausdorffDistanceCartesian('LINESTRING(0 0,10 0,10 10)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 0.5)), toTypeName(hausdorffDistanceCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 0.5));
SELECT toTypeName(frechetDistanceCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(frechetDistanceCartesian('LINESTRING(0 0,10 0,10 10)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(frechetDistanceCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(frechetDistanceCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 0.5)), toTypeName(frechetDistanceCartesian('LINESTRING(0 0,10 0,10 10)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 0.5)), toTypeName(frechetDistanceCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 0.5));
SELECT toTypeName(minimumClearance(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(minimumClearance('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(minimumClearance(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(minimumClearanceLine(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(minimumClearanceLine('POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(minimumClearanceLine(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))')));
SELECT toTypeName(lineInterpolatePointCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 0.5)), toTypeName(lineInterpolatePointCartesian('LINESTRING(0 0,10 0,10 10)', 0.5)), toTypeName(lineInterpolatePointCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), 0.5));
SELECT toTypeName(lineInterpolatePointsCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 0.5)), toTypeName(lineInterpolatePointsCartesian('LINESTRING(0 0,10 0,10 10)', 0.5)), toTypeName(lineInterpolatePointsCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), 0.5));
SELECT toTypeName(lineInterpolatePointsCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 0.5, false)), toTypeName(lineInterpolatePointsCartesian('LINESTRING(0 0,10 0,10 10)', 0.5, false)), toTypeName(lineInterpolatePointsCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), 0.5, false));
SELECT toTypeName(lineLocatePointCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPoint('POINT(3 4)'))), toTypeName(lineLocatePointCartesian('LINESTRING(0 0,10 0,10 10)', 'POINT(3 4)')), toTypeName(lineLocatePointCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POINT(3 4)')));
SELECT toTypeName(lineSubstringCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 0.25, 0.75)), toTypeName(lineSubstringCartesian('LINESTRING(0 0,10 0,10 10)', 0.25, 0.75)), toTypeName(lineSubstringCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), 0.25, 0.75));
SELECT toTypeName(azimuthCartesian(readWKTPoint('POINT(3 4)'), readWKTPoint('POINT(1 1)'))), toTypeName(azimuthCartesian('POINT(3 4)', 'POINT(1 1)')), toTypeName(azimuthCartesian(readWKT('POINT(3 4)'), readWKT('POINT(1 1)')));
SELECT toTypeName(angleCartesian(readWKTPoint('POINT(3 4)'), readWKTPoint('POINT(1 1)'), readWKTPoint('POINT(5 0)'))), toTypeName(angleCartesian('POINT(3 4)', 'POINT(1 1)', 'POINT(5 0)')), toTypeName(angleCartesian(readWKT('POINT(3 4)'), readWKT('POINT(1 1)'), readWKT('POINT(5 0)')));
SELECT toTypeName(angleCartesian(readWKTPoint('POINT(3 4)'), readWKTPoint('POINT(1 1)'), readWKTPoint('POINT(5 0)'), readWKTPoint('POINT(6 6)'))), toTypeName(angleCartesian('POINT(3 4)', 'POINT(1 1)', 'POINT(5 0)', 'POINT(6 6)')), toTypeName(angleCartesian(readWKT('POINT(3 4)'), readWKT('POINT(1 1)'), readWKT('POINT(5 0)'), readWKT('POINT(6 6)')));
SELECT toTypeName(angleCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTLineString('LINESTRING(0 0,1 1)'))), toTypeName(angleCartesian('LINESTRING(0 0,10 0,10 10)', 'LINESTRING(0 0,1 1)')), toTypeName(angleCartesian(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('LINESTRING(0 0,1 1)')));
SELECT toTypeName(projectCartesian(readWKTPoint('POINT(3 4)'), 5, 1)), toTypeName(projectCartesian('POINT(3 4)', 5, 1)), toTypeName(projectCartesian(readWKT('POINT(3 4)'), 5, 1));
SELECT toTypeName(projectCartesian(readWKTPoint('POINT(3 4)'), readWKTPoint('POINT(1 1)'), 5)), toTypeName(projectCartesian('POINT(3 4)', 'POINT(1 1)', 5)), toTypeName(projectCartesian(readWKT('POINT(3 4)'), readWKT('POINT(1 1)'), 5));
SELECT toTypeName(minimumBoundingRadius(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'))), toTypeName(minimumBoundingRadius('MULTIPOINT((0 0),(4 0),(2 3))')), toTypeName(minimumBoundingRadius(readWKT('MULTIPOINT((0 0),(4 0),(2 3))'))) SETTINGS print_pretty_type_names = 0;
SELECT toTypeName(minimumBoundingCircle(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'))), toTypeName(minimumBoundingCircle('MULTIPOINT((0 0),(4 0),(2 3))')), toTypeName(minimumBoundingCircle(readWKT('MULTIPOINT((0 0),(4 0),(2 3))')));
SELECT toTypeName(minimumBoundingCircle(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'), 4)), toTypeName(minimumBoundingCircle('MULTIPOINT((0 0),(4 0),(2 3))', 4)), toTypeName(minimumBoundingCircle(readWKT('MULTIPOINT((0 0),(4 0),(2 3))'), 4));
SELECT toTypeName(geometricMedian(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'))), toTypeName(geometricMedian('MULTIPOINT((0 0),(4 0),(2 3))')), toTypeName(geometricMedian(readWKT('MULTIPOINT((0 0),(4 0),(2 3))')));
SELECT toTypeName(geometricMedian(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1)), toTypeName(geometricMedian('MULTIPOINT((0 0),(4 0),(2 3))', 0.1)), toTypeName(geometricMedian(readWKT('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1));
SELECT toTypeName(geometricMedian(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1, 5)), toTypeName(geometricMedian('MULTIPOINT((0 0),(4 0),(2 3))', 0.1, 5)), toTypeName(geometricMedian(readWKT('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1, 5));
SELECT toTypeName(geometricMedian(readWKTMultiPoint('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1, 5, false)), toTypeName(geometricMedian('MULTIPOINT((0 0),(4 0),(2 3))', 0.1, 5, false)), toTypeName(geometricMedian(readWKT('MULTIPOINT((0 0),(4 0),(2 3))'), 0.1, 5, false));

-- The geometry data types as arguments: the same results as with strings.
SELECT ST_AsText(ST_Centroid(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,1 4,4 4,4 1,1 1))')), 9);
SELECT ST_AsText(ST_Centroid(readWKTMultiLineString('MULTILINESTRING((0 0,10 0),(20 0,20 30))')), 9);
SELECT ST_AsText(ST_PointOnSurface(readWKTMultiPolygon('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 0,12 0,12 6,10 6,10 0)))')), 9);
SELECT round(ST_Distance(readWKTPoint('POINT(4 5.5)'), readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))')), 9);
SELECT ST_AsText(ST_ClosestPoint(readWKTMultiPolygon('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))'), readWKTPoint('POINT(7 12)')), 9);
SELECT ST_AsText(ST_ShortestLine(readWKTMultiPoint('MULTIPOINT((0 0),(20 20))'), readWKTMultiLineString('MULTILINESTRING((5 0,5 10),(18 18,18 30))')), 9);
SELECT ST_DWithin(readWKTLineString('LINESTRING(0 0,10 0)'), readWKTLineString('LINESTRING(3 4,7 6)'), 4.5);
SELECT ST_DWithin(readWKTLineString('LINESTRING(0 0,10 0)'), readWKTLineString('LINESTRING(3 4,7 6)'), 3.5);
SELECT ST_DFullyWithin(readWKTLineString('LINESTRING(0 0,10 0)'), readWKTPolygon('POLYGON((2 -1,8 -1,8 1,2 1,2 -1))'), 3);
SELECT round(ST_MaxDistance(readWKTLineString('LINESTRING(12 0,20 8)'), readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))')), 9);
SELECT ST_AsText(ST_LongestLine(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((6 2,9 0,9 5,6 2))')), 9);
SELECT round(ST_MaxDistance(readWKTMultiPoint('MULTIPOINT((1 1),(2 5),(7 2))')), 9);
SELECT ST_AsText(ST_LongestLine(readWKTMultiPoint('MULTIPOINT((1 1),(2 5),(7 2))')), 9);
SELECT ST_PointInsideCircle(readWKTPoint('POINT(1 2)'), 0.5, 2, 3);
SELECT round(ST_HausdorffDistance(readWKTLineString('LINESTRING(130 0,0 0,0 150)'), readWKTLineString('LINESTRING(10 10,10 150,130 10)'), 0.5), 9);
SELECT round(ST_FrechetDistance(readWKTLineString('LINESTRING(0 0,100 0)'), readWKTLineString('LINESTRING(0 0,50 50,100 0)')), 9);
SELECT round(ST_MinimumClearance(readWKTPolygon('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))')), 9);
SELECT ST_AsText(ST_MinimumClearanceLine(readWKTPolygon('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))')), 9);
SELECT ST_AsText(ST_LineInterpolatePoint(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 0.75), 9);
SELECT round(ST_LineLocatePoint(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), readWKTPoint('POINT(5 3)')), 9);
SELECT ST_AsText(ST_LineSubstring(readWKTMultiLineString('MULTILINESTRING((0 0,10 0),(20 0,30 0))'), 0.25, 0.75), 9);
SELECT round(ST_Azimuth(readWKTPoint('POINT(0 0)'), readWKTPoint('POINT(-3 7)')), 9);
SELECT round(ST_Angle(readWKTPoint('POINT(3 1)'), readWKTPoint('POINT(1 1)'), readWKTPoint('POINT(-2 5)')), 9);
SELECT round(ST_Angle(readWKTPoint('POINT(0 0)'), readWKTPoint('POINT(2 1)'), readWKTPoint('POINT(5 5)'), readWKTPoint('POINT(3 9)')), 9);
SELECT round(ST_Angle(readWKTLineString('LINESTRING(1 1,2 5,7 3)'), readWKTLineString('LINESTRING(0 0,-4 -1)')), 9);
SELECT ST_AsText(ST_Project(readWKTPoint('POINT(1 1)'), readWKTPoint('POINT(4 5)'), 5), 9);
SELECT ST_AsText(ST_Project(readWKTPoint('POINT(1 1)'), 3, -pi() / 3), 9);
SELECT ST_AsText(ST_MinimumBoundingCircle(readWKTPolygon('POLYGON((1 1,7 2,6 9,2 6,1 1))'), 3), 6);
SELECT ST_AsText(ST_GeometricMedian(readWKTMultiPoint('MULTIPOINT((1 1),(1 1),(5 3),(2 9),(8 8))')), 6);

-- Geometry as arguments: the same results as with strings.
SELECT ST_AsText(ST_Centroid(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,1 4,4 4,4 1,1 1))')), 9);
SELECT ST_AsText(ST_Centroid(readWKT('MULTILINESTRING((0 0,10 0),(20 0,20 30))')), 9);
SELECT ST_AsText(ST_PointOnSurface(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 0,12 0,12 6,10 6,10 0)))')), 9);
SELECT round(ST_Distance(readWKT('POINT(4 5.5)'), readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))')), 9);
SELECT ST_AsText(ST_ClosestPoint(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((10 10,14 10,14 14,10 14,10 10)))'), readWKT('POINT(7 12)')), 9);
SELECT ST_AsText(ST_ShortestLine(readWKT('MULTIPOINT((0 0),(20 20))'), readWKT('MULTILINESTRING((5 0,5 10),(18 18,18 30))')), 9);
SELECT ST_DWithin(readWKT('LINESTRING(0 0,10 0)'), readWKT('LINESTRING(3 4,7 6)'), 4.5);
SELECT ST_DWithin(readWKT('LINESTRING(0 0,10 0)'), readWKT('LINESTRING(3 4,7 6)'), 3.5);
SELECT ST_DFullyWithin(readWKT('LINESTRING(0 0,10 0)'), readWKT('POLYGON((2 -1,8 -1,8 1,2 1,2 -1))'), 3);
SELECT round(ST_MaxDistance(readWKT('LINESTRING(12 0,20 8)'), readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))')), 9);
SELECT ST_AsText(ST_LongestLine(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POLYGON((6 2,9 0,9 5,6 2))')), 9);
SELECT round(ST_MaxDistance(readWKT('MULTIPOINT((1 1),(2 5),(7 2))')), 9);
SELECT ST_AsText(ST_LongestLine(readWKT('MULTIPOINT((1 1),(2 5),(7 2))')), 9);
SELECT ST_PointInsideCircle(readWKT('POINT(1 2)'), 0.5, 2, 3);
SELECT round(ST_HausdorffDistance(readWKT('LINESTRING(130 0,0 0,0 150)'), readWKT('LINESTRING(10 10,10 150,130 10)'), 0.5), 9);
SELECT round(ST_FrechetDistance(readWKT('LINESTRING(0 0,100 0)'), readWKT('LINESTRING(0 0,50 50,100 0)')), 9);
SELECT round(ST_MinimumClearance(readWKT('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))')), 9);
SELECT ST_AsText(ST_MinimumClearanceLine(readWKT('POLYGON((0 0,1 0,1 1,0.5 3.2e-4,0 0))')), 9);
SELECT ST_AsText(ST_LineInterpolatePoint(readWKT('LINESTRING(0 0,10 0,10 10)'), 0.75), 9);
SELECT round(ST_LineLocatePoint(readWKT('LINESTRING(0 0,10 0,10 10)'), readWKT('POINT(5 3)')), 9);
SELECT ST_AsText(ST_LineSubstring(readWKT('MULTILINESTRING((0 0,10 0),(20 0,30 0))'), 0.25, 0.75), 9);
SELECT round(ST_Azimuth(readWKT('POINT(0 0)'), readWKT('POINT(-3 7)')), 9);
SELECT round(ST_Angle(readWKT('POINT(3 1)'), readWKT('POINT(1 1)'), readWKT('POINT(-2 5)')), 9);
SELECT round(ST_Angle(readWKT('POINT(0 0)'), readWKT('POINT(2 1)'), readWKT('POINT(5 5)'), readWKT('POINT(3 9)')), 9);
SELECT round(ST_Angle(readWKT('LINESTRING(1 1,2 5,7 3)'), readWKT('LINESTRING(0 0,-4 -1)')), 9);
SELECT ST_AsText(ST_Project(readWKT('POINT(1 1)'), readWKT('POINT(4 5)'), 5), 9);
SELECT ST_AsText(ST_Project(readWKT('POINT(1 1)'), 3, -pi() / 3), 9);
SELECT ST_AsText(ST_MinimumBoundingCircle(readWKT('POLYGON((1 1,7 2,6 9,2 6,1 1))'), 3), 6);
SELECT ST_AsText(ST_GeometricMedian(readWKT('MULTIPOINT((1 1),(1 1),(5 3),(2 9),(8 8))')), 6);

-- What differs with the geometry data types: the type of the result is fixed, and there is no NULL.
SELECT ST_AsText(ST_LineInterpolatePoints(readWKTLineString('LINESTRING(0 0,10 0)'), 0.25), 9);
SELECT ST_AsText(ST_LineInterpolatePoints(readWKTLineString('LINESTRING(0 0,10 0)'), 0.6), 9);
SELECT ST_AsText(ST_LineInterpolatePoints(readWKT('LINESTRING(0 0,10 0)'), 0.6), 9);
SELECT minimumBoundingRadius(readWKTLineString('LINESTRING(0 0,2 0)')), minimumBoundingRadius('LINESTRING(0 0,2 0)');
SELECT minimumBoundingRadius(CAST(NULL AS Nullable(String)));
SELECT ST_AsText(ST_Centroid(CAST((1, 2) AS Point))), ST_AsText(ST_Centroid(CAST([(0, 0), (10, 0), (10, 10)] AS LineString)));
SELECT ST_AsText(ST_Centroid(CAST([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)] AS Ring))), ST_Distance(CAST([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)] AS Ring), CAST((7, 8) AS Point));
SELECT ST_Distance(CAST([] AS LineString), CAST((1, 1) AS Point)), ST_AsText(ST_ShortestLine(CAST([] AS LineString), CAST((1, 1) AS Point))), ST_AsText(ST_ClosestPoint(CAST([] AS LineString), CAST((1, 1) AS Point))), ST_DWithin(CAST([] AS LineString), CAST((1, 1) AS Point), 5);
SELECT ST_Azimuth(CAST((1, 1) AS Point), CAST((1, 1) AS Point)), ST_AsText(ST_Centroid(CAST([] AS Polygon))), ST_AsText(ST_LineInterpolatePoints(CAST([] AS LineString), 0.5)), minimumBoundingRadius(CAST([] AS MultiPoint));
SELECT distanceCartesian(CAST((nan, 1) AS Point), CAST((0, 0) AS Point));

-- Arguments that are not constants.
SELECT ST_AsText(ST_LineInterpolatePoint('LINESTRING(0 0,10 0,10 10)', number / 4)) FROM numbers(5) ORDER BY number;
SELECT ST_Distance(g, 'POINT(3 4)') FROM (SELECT arrayJoin(['POINT(0 0)', 'LINESTRING(0 0,10 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT EMPTY']) AS g);
SELECT ST_AsText(ST_ClosestPoint(g, 'POINT(3 4)')) FROM (SELECT arrayJoin(['POINT(0 0)', 'LINESTRING(0 0,10 0)', 'MULTIPOINT((3 5),(9 9))']) AS g);
SELECT ST_DWithin('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POINT(13 5)', number) FROM numbers(5) ORDER BY number;
SELECT ST_AsText(ST_Project('POINT(1 1)', 'POINT(4 5)', number * 5), 9) FROM numbers(3) ORDER BY number;
SELECT ST_PointInsideCircle(CAST((number, 0) AS Point), 0, 0, 2) FROM numbers(4) ORDER BY number;
SELECT ST_Distance(materialize('POINT(0 0)'), materialize('POINT(3 4)')), ST_AsText(ST_ShortestLine(materialize('POINT(3 4)'), materialize('LINESTRING(0 0,10 0)'))), ST_MaxDistance(materialize('POINT(0 0)'), 'LINESTRING(3 4,6 8)');

-- Errors.
SELECT ST_DWithin('POINT(0 0)', 'POINT(1 1)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_DFullyWithin('POINT(0 0)', 'POINT(1 1)', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_HausdorffDistance('LINESTRING(0 0,1 1)', 'LINESTRING(0 1,1 2)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_HausdorffDistance('LINESTRING(0 0,1 1)', 'LINESTRING(0 1,1 2)', 1.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_FrechetDistance('LINESTRING(0 0,1 1)', 'LINESTRING(0 1,1 2)', 1.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineInterpolatePoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineInterpolatePoint('LINESTRING(0 0,10 0)', 1.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineInterpolatePoint('LINESTRING(0 0,10 0)', -0.1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineInterpolatePoints('POINT(1 1)', 0.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineInterpolatePoints('LINESTRING(0 0,10 0)', 2); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineLocatePoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineLocatePoint('LINESTRING(0 0,10 0)', 'LINESTRING(1 1,2 2)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineSubstring('POINT(1 1)', 0, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineSubstring('LINESTRING(0 0,10 0)', 0.7, 0.2); -- { serverError BAD_ARGUMENTS }
SELECT ST_LineSubstring('LINESTRING(0 0,10 0)', 0, 1.5); -- { serverError BAD_ARGUMENTS }
SELECT ST_Azimuth('LINESTRING(0 0,1 1)', 'POINT(0 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Azimuth('POINT EMPTY', 'POINT(0 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Angle('LINESTRING(0 0,1 1)', 'POINT(0 0)', 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Angle('POINT EMPTY', 'POINT(0 0)', 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Project('LINESTRING(0 0,1 1)', 1, 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Project('POINT(0 0)', 'LINESTRING(0 0,1 1)', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_MinimumBoundingCircle('LINESTRING(0 0,2 0)', 0); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometricMedian('LINESTRING(0 0,1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 1e-9, -1); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeometricMedian('MULTIPOINT((0 0),(1 1),(2 2),(200 200))', 1e-12, 2, true); -- { serverError BAD_ARGUMENTS }
SELECT distanceCartesian(CAST([(nan, 1), (0, 0)] AS LineString), CAST((0, 0) AS Point)); -- { serverError BAD_ARGUMENTS }
SELECT pointInsideCircle(readWKTLineString('LINESTRING(0 0,1 1)'), 0, 0, 5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT distanceCartesian('POINT(0 0)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT azimuthCartesian('POINT(0 0)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The distance to the inside of a horizontal or of a vertical segment is the difference of one coordinate,
-- so it has no rounding error: a point at the distance 0.1 from such a segment is within 0.1 of it.
SELECT ST_Distance('POINT(0.3 0.1)', 'LINESTRING(0.3 0.2,0.35 0.2,0.35 0.225)'), ST_DWithin('POINT(0.3 0.1)', 'LINESTRING(0.3 0.2,0.35 0.2,0.35 0.225)', 0.1);
SELECT ST_Distance('POINT(0.3 2.4)', 'LINESTRING(0.2 2.5,0.9 2.5)'), ST_Distance('LINESTRING(0.2 2.5,0.9 2.5)', 'POINT(0.3 2.4)') = 2.5 - 2.4;
SELECT ST_Distance('POINT(2.4 0.3)', 'POLYGON((2.5 0.2,3 0.2,3 0.9,2.5 0.9,2.5 0.2))'), ST_DWithin('POLYGON((2.5 0.2,3 0.2,3 0.9,2.5 0.9,2.5 0.2))', 'POINT(2.4 0.3)', 2.5 - 2.4);
