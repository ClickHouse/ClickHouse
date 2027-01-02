-- The relations and the distances with the names of PostGIS for collections of geometries of different types,
-- and the functions of the lines and of the vertices of a geometry.

SELECT '-- A collection is the union of its members';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_Intersects(c, 'POINT(3 3)'), ST_Intersects('POINT(5 5)', c), ST_Intersects(c, 'LINESTRING(20 0,20 9)'), ST_Disjoint(c, 'POINT(5 5)'), ST_Disjoint(c, 'GEOMETRYCOLLECTION(POINT(5 5),POINT(10 1))');
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_Covers('POLYGON((-1 -1,13 -1,13 12,-1 12,-1 -1))', c), ST_Covers('POLYGON((0 0,13 0,13 12,0 12,0 0))', c), ST_Covers('POLYGON((1 0,13 0,13 12,1 12,1 0))', c), ST_CoveredBy(c, 'POLYGON((-1 -1,13 -1,13 12,-1 12,-1 -1))');
-- The members of one dimension are one geometry: the polygons are united, so they can overlap and share sides.
SELECT ST_Contains(c, 'LINESTRING(1 1,7 1)'), ST_Within('POLYGON((1 1,7 1,7 3,1 3,1 1))', c), ST_Covers(c, 'POINT(4 2)'), ST_Touches(c, 'POINT(8 2)'), ST_Overlaps(c, 'POLYGON((6 1,10 1,10 3,6 3,6 1))'), ST_Relate(c, 'LINESTRING(1 1,7 1)')
FROM (SELECT 'GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((4 0,8 0,8 4,4 4,4 0)),POLYGON((3 1,5 1,5 3,3 3,3 1)))' AS c);
SELECT ST_Equals('GEOMETRYCOLLECTION(LINESTRING(0 0,5 0),LINESTRING(5 0,9 0))', 'LINESTRING(0 0,9 0)'), ST_Crosses('GEOMETRYCOLLECTION(LINESTRING(0 0,5 0),LINESTRING(5 0,9 0))', 'LINESTRING(5 -1,5 1)'), ST_Relate('GEOMETRYCOLLECTION(POINT(1 1),POINT(2 2))', 'POINT(1 1)'), ST_Relate('GEOMETRYCOLLECTION(POINT(1 1),POINT(2 2))', 'POINT(1 1)', 'T*F**FFF*');
SELECT ST_Intersects(c, 'POINT(1 1)'), ST_Disjoint(c, 'POINT(1 1)'), ST_Covers('POINT(1 1)', c), ST_Contains(c, 'POINT(1 1)'), ST_Relate(c, 'POINT(1 1)') FROM (SELECT 'GEOMETRYCOLLECTION EMPTY' AS c);
-- A relation that does not follow from the relations of the members is not computed for members of different dimensions.
SELECT ST_Contains('GEOMETRYCOLLECTION(POINT(10 1),POLYGON((0 0,4 0,4 4,0 4,0 0)))', 'POINT(1 1)'); -- { serverError NOT_IMPLEMENTED }
SELECT ST_Relate('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(1 1)'); -- { serverError NOT_IMPLEMENTED }
SELECT ST_Covers('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(10 1)'); -- { serverError NOT_IMPLEMENTED }

SELECT '-- The distance and the nearest points are the ones of the nearest members';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_Distance(c, 'POINT(20 1)'), ST_Distance('POINT(5 5)', c), ST_DWithin(c, 'POINT(20 1)', 9.5), ST_DWithin(c, 'POINT(20 1)', 9.4), ST_AsText(ST_ClosestPoint(c, 'POINT(20 1)')), ST_AsText(ST_ShortestLine('POINT(5 5)', c)), ST_AsText(ST_ShortestLine(c, 'POINT(-3 0)'));
SELECT ST_Distance(c, 'POINT(1 1)'), ST_AsText(ST_ClosestPoint(c, 'POINT(1 1)')), ST_AsText(ST_ShortestLine(c, 'POINT(1 1)')), ST_DWithin(c, 'POINT(1 1)', 100), ST_MaxDistance(c, 'POINT(1 1)') FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT EMPTY,POINT(4 5))']) AS c);
SELECT round(ST_DistanceSphere('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(10 2)'), 3), ST_AsText(closestPointSpherical('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(10 2)')), ST_AsText(shortestLineSpheroid('POINT(10 2)', 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))'));
-- The distance on the spheroid is the one of the points that are the nearest on the sphere, as for a multi-geometry:
-- here the second point of the collection is nearer on the spheroid, and the first one on the sphere.
WITH 'POINT(0 0)' AS p, 'GEOMETRYCOLLECTION(POINT(1 0),POINT(0 1.001))' AS c, 'MULTIPOINT(1 0,0 1.001)' AS m
SELECT round(distanceSpheroid(p, c), 3), round(distanceSpheroid(p, m), 3), round(distanceSpheroid(c, p), 3), round(lengthSpheroid(shortestLineSpheroid(p, c)), 3), dWithinSpheroid(p, c, 111000), dWithinSpheroid(p, m, 111000), dWithinSpheroid(c, p, 111320), dWithinSpheroid(p, m, 111320), dWithinSpheroid('GEOMETRYCOLLECTION EMPTY', p, 1e9), distanceSpheroid('GEOMETRYCOLLECTION EMPTY', p);
-- Two points whose distances on the sphere differ by less than the distance in meters is rounded to: the nearest one
-- on the sphere is still the one that is measured, in any order of the members and for a point and a line as well.
WITH 'POINT(0 0)' AS p, 'GEOMETRYCOLLECTION(POINT(0 1.00000000000002),POINT(1 0))' AS c, 'GEOMETRYCOLLECTION(POINT(1 0),POINT(0 1.00000000000002))' AS r, 'MULTIPOINT(0 1.00000000000002,1 0)' AS m
SELECT round(distanceSpheroid(p, c), 3), round(distanceSpheroid(p, r), 3), round(distanceSpheroid(p, m), 3), dWithinSpheroid(p, c, 111000), dWithinSpheroid(p, r, 111000), dWithinSpheroid(p, m, 111000), asText(closestPointSpheroid(c, p)), asText(closestPointSpheroid(r, p)), asText(shortestLineSpheroid(p, c)), asText(shortestLineSpheroid(p, r));
WITH 'POINT(0 0)' AS p, 'GEOMETRYCOLLECTION(POINT(0 1.00000000000002),LINESTRING(1 0,2 0))' AS c, 'GEOMETRYCOLLECTION(LINESTRING(1 0,2 0),POINT(0 1.00000000000002))' AS r
SELECT round(distanceSpheroid(p, c), 3), round(distanceSpheroid(p, r), 3), dWithinSpheroid(p, c, 111000), dWithinSpheroid(p, r, 111000), asText(closestPointSpheroid(c, p)), asText(closestPointSpheroid(r, p));
SELECT ST_MaxDistance('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(0 0)'), ST_AsText(ST_LongestLine('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5))', 'POINT(0 0)'));
-- Two collections of thousands of members: the points and the lines of each are one geometry for these functions,
-- and not millions of pairs of members. The results are the ones of the multi-geometries of the same points.
WITH arrayMap(i -> concat(toString(intHash64(i) % 100000), ' ', toString(intHash64(i + 1000000) % 100000)), range(1000)) AS pa,
     arrayMap(i -> concat(toString(200000 + intHash64(i + 5000000) % 100000), ' ', toString(intHash64(i + 7000000) % 100000)), range(1000)) AS pb,
     concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(x -> concat('POINT(', x, ')'), pa), ','), ')') AS a,
     concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(x -> concat('POINT(', x, ')'), pb), ','), ',LINESTRING(400000 0,400000 9),POLYGON((500000 0,500009 0,500009 9,500000 0)))') AS b,
     concat('MULTIPOINT(', arrayStringConcat(arrayMap(x -> concat('(', x, ')'), pa), ','), ')') AS ma,
     concat('MULTIPOINT(', arrayStringConcat(arrayMap(x -> concat('(', x, ')'), pb), ','), ')') AS mb
SELECT ST_Distance(a, b) = ST_Distance(ma, mb), ST_Distance(a, b), ST_AsText(ST_ShortestLine(a, b)) = ST_AsText(ST_ShortestLine(ma, mb)), ST_AsText(ST_ClosestPoint(b, a)) = ST_AsText(ST_ClosestPoint(mb, ma)),
    ST_DWithin(a, b, ST_Distance(ma, mb)), ST_DWithin(a, b, ST_Distance(ma, mb) - 1), ST_Intersects(a, b), ST_Disjoint(a, b), ST_Intersects(a, concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(x -> concat('POINT(', x, ')'), arrayReverse(pa)), ','), ')'));

-- Every point of the second argument is within the distance of the first one.
SELECT ST_DFullyWithin('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POINT(5 5),LINESTRING(1 1,6 1))', 2), ST_DFullyWithin('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POINT(5 5),LINESTRING(1 1,6.5 1))', 2), ST_DFullyWithin('GEOMETRYCOLLECTION(POINT(0 0),POINT(10 0))', 'LINESTRING(1 0,9 0)', 4), ST_DFullyWithin('GEOMETRYCOLLECTION(POINT(0 0),POINT(10 0))', 'LINESTRING(1 0,9 0)', 5);

SELECT '-- The lines, the rings and the points of the members';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_HausdorffDistance(c, 'POINT(3 3)'), ST_HausdorffDistance('LINESTRING(0 7,5 3,9 8,14 5)', c), ST_FrechetDistance(c, 'LINESTRING(0 7,5 3,9 8,14 5)'), ST_MinimumClearance(c), ST_AsText(ST_MinimumClearanceLine(c), 6);
SELECT ST_HausdorffDistance(c, 'POINT(3 3)'), ST_FrechetDistance(c, 'POINT(3 3)'), ST_MinimumClearance(c), ST_AsText(ST_MinimumClearanceLine(c)) FROM (SELECT 'GEOMETRYCOLLECTION EMPTY' AS c);
SELECT ST_AsText(ST_Boundary(c)) FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,1 2),(4 3,6 3,6 4,4 3)))', 'GEOMETRYCOLLECTION(LINESTRING(0 0,3 5),LINESTRING(3 5,7 2,11 9))', 'GEOMETRYCOLLECTION(POLYGON((0 0,6 1,5 7,0 0)))', 'GEOMETRYCOLLECTION(POINT(1 1))', 'GEOMETRYCOLLECTION EMPTY']) AS c);
SELECT ST_AsText(ST_LineMerge(c)), ST_AsText(ST_BuildArea(c)) FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5),LINESTRING(3 5,7 2),POLYGON((1 2,9 1,12 6,1 2)))', 'GEOMETRYCOLLECTION(LINESTRING(0 0,4 0),LINESTRING(4 0,4 4),LINESTRING(4 4,0 0))', 'GEOMETRYCOLLECTION(POINT(1 1))', 'GEOMETRYCOLLECTION EMPTY']) AS c);
