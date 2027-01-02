-- The set operations with the names of PostGIS (`ST_Intersection`, `ST_Union`, `ST_Difference`, `ST_SymDifference`,
-- `ST_UnaryUnion`) with collections of geometries of different types: a result with parts of different dimensions
-- is a collection, and an argument can be one.

SELECT '-- Two geometries: the polygons, the lines, the points of the result';
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((4 0,8 0,8 1,4 1,4 0)),((0 4,-1 5,-1 4,0 4)))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,10 0)', 'MULTILINESTRING((2 0,5 0),(7 -1,7 1),(8 0,9 0),(1 -1,1 1))')), ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(4 1,4 3,6 3,6 5,4 4)'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 2,6 2)')), ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 2,6 2)'));
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(9 9),(4 2))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), ST_AsText(ST_Difference('LINESTRING(2 2,6 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
-- Geometries that are apart are returned as they are, in their order.
SELECT ST_AsText(ST_Union('POINT(9 9)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((20 20,30 30),(40 40,50 50))'));
-- An area that collapses into a line on a precision grid.
SELECT ST_AsText(ST_Union('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((10 5,20 5.2,20 5,10 5))', 1)), ST_AsText(ST_Difference('POLYGON((10 5,20 5.2,20 5,10 5))', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 1));
-- The result has the type of the result of any other row.
SELECT toTypeName(ST_Intersection('POINT(1 1)', 'POINT(1 1)')), toTypeName(ST_Union([(0., 0.), (1., 1.)]::LineString, (5., 5.)::Point)), ST_AsText(ST_Union([(0., 0.), (1., 1.)]::LineString, (5., 5.)::Point));

SELECT '-- A collection of points or of lines is the multi-geometry of them';
SELECT ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(50 50,60 60))', 'MULTILINESTRING((2 0,5 0),(7 -1,7 1))')), ST_AsText(ST_Union('GEOMETRYCOLLECTION(POINT(1 1),POINT(5 0))', 'LINESTRING(5 -5,5 5)'));
SELECT ST_AsText(ST_Union('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),LINESTRING(5 -5,5 5))', 'POINT(70 70)')), ST_AsText(ST_SymDifference('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0))', 'GEOMETRYCOLLECTION(LINESTRING(5 0,15 0))'));

SELECT '-- Any other collection: the points, the lines, the polygons of the result';
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_AsText(ST_Intersection(c, 'POINT(3 3)')), ST_AsText(ST_Intersection(c, 'LINESTRING(0 7,5 3,9 8,14 5)'), 6), ST_AsText(ST_Intersection('POLYGON((6 3,15 4,14 10,8 9,6 3))', c), 6);
WITH 'GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))' AS c
SELECT ST_AsText(ST_Union(c, 'POINT(3 3)'), 6), ST_AsText(ST_Difference(c, 'POLYGON((6 3,15 4,14 10,8 9,6 3))'), 6), ST_AsText(ST_Difference('LINESTRING(0 7,5 3,9 8,14 5)', c), 6);
SELECT ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(LINESTRING(0 0,10 0),POLYGON((0 -5,10 -5,10 5,0 5,0 -5)))', 'LINESTRING(5 -10,5 10)')), ST_AsText(ST_Union('GEOMETRYCOLLECTION(POINT(5 0),LINESTRING(0 0,10 0))', 'POINT(20 0)'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POLYGON((2 2,6 2,6 6,2 6,2 2)),POLYGON((4 0,8 0,8 1,4 1,4 0)),POLYGON((0 4,-1 5,-1 4,0 4)))'));
SELECT ST_AsText(ST_Union('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((2 2,6 2,6 6,2 6,2 2)))', 'POINT(50 50)')), ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(POINT(2 0),LINESTRING(0 0,10 0))', 'GEOMETRYCOLLECTION(POINT(3 0),LINESTRING(1 0,5 0))'));
SELECT ST_AsText(ST_Difference('GEOMETRYCOLLECTION(POLYGON((0 0,4 0,4 4,0 4,0 0)),LINESTRING(-5 2,9 2))', 'GEOMETRYCOLLECTION(POLYGON((2 -1,3 -1,3 5,2 5,2 -1)),LINESTRING(6 2,7 2))'));
-- A point of an argument is looked for on the lines as they were given: the point (5 9) is on the line from (3 12) to (11 0),
-- which another line crosses in a point that has no exact coordinates. (PostGIS looks at the pieces of the line: it has
-- no point in the intersection and keeps the point in the union; it also keeps a point of the first argument that is on
-- a line of the second one in the difference.)
WITH 'GEOMETRYCOLLECTION(POINT(5 9),POINT(3 11),POLYGON((20 20,21 20,20 21,20 20)))' AS a, 'GEOMETRYCOLLECTION(LINESTRING(3 12,11 0),LINESTRING(8 12,4 9),POLYGON((30 30,31 30,30 31,30 30)))' AS b
SELECT ST_AsText(ST_Intersection(a, b)), ST_AsText(ST_CollectionExtract(ST_Union(a, b), 1)), ST_AsText(ST_Difference(a, b)), ST_AsText(ST_CollectionExtract(ST_SymDifference(b, a), 1));
-- The symmetric difference is symmetric (PostGIS loses the points and the lines of the second collection).
SELECT ST_AsText(ST_SymDifference('GEOMETRYCOLLECTION(POINT(50 50),LINESTRING(0 0,10 0),POLYGON((0 1,4 1,4 4,0 1)))', 'GEOMETRYCOLLECTION(POINT(60 60),LINESTRING(5 0,15 0))')), ST_AsText(ST_SymDifference('GEOMETRYCOLLECTION(POINT(60 60),LINESTRING(5 0,15 0))', 'GEOMETRYCOLLECTION(POINT(50 50),LINESTRING(0 0,10 0),POLYGON((0 1,4 1,4 4,0 1)))'));
-- With a precision grid (PostGIS refuses it for a collection).
SELECT ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(POINT(1.1 1.9),LINESTRING(-3.2 1.8,-1.1 2.2),POLYGON((0 0,4.2 0,4.2 4.2,0 4.2,0 0)))', 'LINESTRING(-2.9 2.1,8 2.1)', 1));

-- The polygons of a collection are on the grid as the ones of a geometry are: what collapses disappears.
WITH 'POLYGON((0.1 0.1,0.2 0.1,0.2 0.2,0.1 0.2,0.1 0.1))' AS p
SELECT ST_AsText(ST_Union(concat('GEOMETRYCOLLECTION(', p, ')'), 'POINT(10 10)', 1)), ST_AsText(ST_Union(p, 'POINT(10 10)', 1)), ST_AsText(ST_Difference(concat('GEOMETRYCOLLECTION(', p, ',POINT(5 5))'), 'POINT(10 10)', 1)), ST_AsText(ST_SymDifference('POINT(10 10)', concat('GEOMETRYCOLLECTION(', p, ',POINT(5 5))'), 1));
SELECT ST_AsText(ST_Union('GEOMETRYCOLLECTION(POLYGON((0.2 0.2,4.2 0.1,4.1 3.9,0.1 4.2,0.2 0.2)),POINT(7.4 7.4))', 'POINT(10.3 10.3)', 1)), ST_AsText(ST_Union('POLYGON((0.2 0.2,4.2 0.1,4.1 3.9,0.1 4.2,0.2 0.2))', 'GEOMETRYCOLLECTION(POINT(7.4 7.4),POINT(10.3 10.3))', 1)), ST_AsText(ST_Difference('GEOMETRYCOLLECTION(POLYGON((0.2 0.2,4.2 0.1,4.1 3.9,0.1 4.2,0.2 0.2)),LINESTRING(-3.2 1.8,-1.1 2.2))', 'GEOMETRYCOLLECTION(POLYGON((1.6 -1.2,2.4 -1.2,2.4 5.3,1.6 5.3,1.6 -1.2)))', 1));

SELECT '-- Empty arguments and empty results';
SELECT ST_AsText(ST_Intersection('GEOMETRYCOLLECTION EMPTY', 'POLYGON((0 0,1 0,1 1,0 0))')), ST_AsText(ST_Union('POLYGON((0 0,1 0,1 1,0 0))', 'GEOMETRYCOLLECTION EMPTY')), ST_AsText(ST_Difference('GEOMETRYCOLLECTION(POINT(1 1),POLYGON((0 0,4 0,4 4,0 0)))', 'POINT EMPTY')), ST_AsText(ST_SymDifference('GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT EMPTY)'));
SELECT ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)))', 'POLYGON((10 10,11 10,11 11,10 10))')), ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(0 0,1 1),POLYGON((0 0,1 0,1 1,0 0)))', 'POINT(50 50)')), ST_AsText(ST_Difference('POINT(0.5 0.25)', 'GEOMETRYCOLLECTION(POINT(9 9),POLYGON((0 0,1 0,1 1,0 0)))'));

SELECT '-- The union of the members of one collection, and of an array: the points, the polygons, the lines';
SELECT ST_AsText(ST_UnaryUnion('GEOMETRYCOLLECTION(POINT(10 1),LINESTRING(0 0,3 5,7 2),POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4)))'), 6);
SELECT ST_AsText(ST_UnaryUnion(c)) FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,2 2))', 'GEOMETRYCOLLECTION(POINT(50 50),POINT(60 60),POLYGON((0 0,4 0,4 4,0 4,0 0)),POLYGON((2 2,6 2,6 6,2 6,2 2)))', 'GEOMETRYCOLLECTION EMPTY', 'GEOMETRYCOLLECTION(POINT EMPTY)', 'GEOMETRYCOLLECTION(POINT(1 1),POINT(1 1))']) AS c);
SELECT ST_AsText(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(50 50)', 'LINESTRING(2 2,8 2)'])), ST_AsText(ST_Union(['POINT(50 50)', 'LINESTRING(2 2,8 2)', 'POINT(3 2)']));

SELECT '-- Coordinates of extreme magnitudes';
SELECT ST_AsText(ST_Union('GEOMETRYCOLLECTION(POINT(5e200 0),LINESTRING(0 0,1e201 0))', 'POINT(2e201 0)')), ST_AsText(ST_Intersection('GEOMETRYCOLLECTION(POLYGON((0 0,4e-200 0,4e-200 4e-200,0 4e-200,0 0)),POINT(9e-200 9e-200))', 'LINESTRING(2e-200 -1e-200,2e-200 8e-200)'));
