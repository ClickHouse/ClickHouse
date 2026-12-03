-- The set operations of geometries of all types on the plane, and the functions that build geometries of linework,
-- with the behaviour of the functions of PostGIS: `ST_Intersection`, `ST_Union`, `ST_Difference`, `ST_SymDifference`,
-- `ST_UnaryUnion`, `ST_Node`, `ST_Polygonize`, `ST_BuildArea`, `ST_ReducePrecision`, `ST_Split`, `ST_SharedPaths`.
--
-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7. PostGIS returns a collection
-- where these functions return an array, so an array is printed as PostGIS prints the collection.


-- The intersection: every pair of types.
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('POINT(1 1)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 2,6 2)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));

-- The union: every pair of types.
SELECT ST_AsText(ST_Union('POINT(1 1)', 'POINT(3 3)'));
SELECT ST_AsText(ST_Union('POINT(1 1)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Union('POINT(1 1)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Union('POINT(1 1)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));

-- The difference: every pair of types.
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('POINT(1 1)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 2,6 2)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POINT(3 3)'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));

-- The symmetric difference: every pair of types.
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'POINT(3 3)'));
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'POINT(3 3)'));
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOINT((1 1),(3 2),(5 5))'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POINT(3 3)'));
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'LINESTRING(1 1,5 5)'));
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(3 3)'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POINT(3 3)'));
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))'));

-- Polygons with holes, polygons that touch, lines with common pieces, points on lines.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((5 -1,12 -1,12 5,5 5,5 -1))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((3 3,7 3,7 7,3 7,3 3))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 1,8 1,8 3,4 3,4 1))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,8 4,8 8,4 8,4 4))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 2,4 0,2 0)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 0)', 'POINT(2 0)'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((0 0),(1 1),(2 2))', 'MULTIPOINT((2 2),(1 1),(5 5))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 6,5 5))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,1 1)', 'LINESTRING(5 5,6 6)'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((5 -1,12 -1,12 5,5 5,5 -1))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((3 3,7 3,7 7,3 7,3 3))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 1,8 1,8 3,4 3,4 1))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,8 4,8 8,4 8,4 4))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 2,4 0,2 0)'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,4 0)', 'POINT(2 0)'));
SELECT ST_AsText(ST_Union('MULTIPOINT((0 0),(1 1),(2 2))', 'MULTIPOINT((2 2),(1 1),(5 5))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 6,5 5))'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,1 1)', 'LINESTRING(5 5,6 6)'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((5 -1,12 -1,12 5,5 5,5 -1))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((3 3,7 3,7 7,3 7,3 3))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 1,8 1,8 3,4 3,4 1))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,8 4,8 8,4 8,4 4))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 2,4 0,2 0)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,4 0)', 'POINT(2 0)'));
SELECT ST_AsText(ST_Difference('MULTIPOINT((0 0),(1 1),(2 2))', 'MULTIPOINT((2 2),(1 1),(5 5))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 6,5 5))'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,1 1)', 'LINESTRING(5 5,6 6)'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((5 -1,12 -1,12 5,5 5,5 -1))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))', 'POLYGON((3 3,7 3,7 7,3 7,3 3))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 1,8 1,8 3,4 3,4 1))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,8 4,8 8,4 8,4 4))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,0 4,4 4,4 0,0 0))'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 2,4 0,2 0)'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,4 0)', 'POINT(2 0)'));
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((0 0),(1 1),(2 2))', 'MULTIPOINT((2 2),(1 1),(5 5))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((5 5,6 5,6 6,5 6,5 5))'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,1 1)', 'LINESTRING(5 5,6 6)'));

-- Empty geometries.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Intersection('POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY'));
SELECT ST_AsText(ST_Intersection('LINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Intersection('POINT EMPTY', 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_Intersection('LINESTRING EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Intersection('POLYGON EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Intersection('MULTIPOLYGON EMPTY', 'POINT(1 1)'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,1 1)', 'MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Union('POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY'));
SELECT ST_AsText(ST_Union('LINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Union('POINT EMPTY', 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_Union('LINESTRING EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Union('POLYGON EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Union('MULTIPOLYGON EMPTY', 'POINT(1 1)'));
SELECT ST_AsText(ST_Union('LINESTRING(0 0,1 1)', 'MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Difference('POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY'));
SELECT ST_AsText(ST_Difference('LINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Difference('POINT EMPTY', 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_Difference('LINESTRING EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Difference('POLYGON EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_Difference('MULTIPOLYGON EMPTY', 'POINT(1 1)'));
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,1 1)', 'MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_SymDifference('POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY'));
SELECT ST_AsText(ST_SymDifference('LINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_SymDifference('POINT EMPTY', 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_SymDifference('LINESTRING EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_SymDifference('POLYGON EMPTY', 'POLYGON EMPTY'));
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON EMPTY', 'POINT(1 1)'));
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,1 1)', 'MULTIPOINT EMPTY'));

-- The precision grid.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 1));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0.5));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0), 9);
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', -1), 9);
SELECT ST_AsText(ST_Intersection('LINESTRING(0.2 0.2,3.8 3.9)', 'LINESTRING(0.1 3.9,4.2 0.1)', 1));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((0.2 0.2),(1.4 1.4),(2.6 2.6))', 'MULTIPOINT((0.4 0.4),(2.9 2.9))', 1));
SELECT ST_AsText(ST_Intersection('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 'LINESTRING(-1.2 2.2,5.3 1.8)', 1));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 1));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0.5));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0), 9);
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', -1), 9);
SELECT ST_AsText(ST_Union('LINESTRING(0.2 0.2,3.8 3.9)', 'LINESTRING(0.1 3.9,4.2 0.1)', 1));
SELECT ST_AsText(ST_Union('MULTIPOINT((0.2 0.2),(1.4 1.4),(2.6 2.6))', 'MULTIPOINT((0.4 0.4),(2.9 2.9))', 1));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 1));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0.5));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0), 9);
SELECT ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', -1), 9);
SELECT ST_AsText(ST_Difference('LINESTRING(0.2 0.2,3.8 3.9)', 'LINESTRING(0.1 3.9,4.2 0.1)', 1));
SELECT ST_AsText(ST_Difference('MULTIPOINT((0.2 0.2),(1.4 1.4),(2.6 2.6))', 'MULTIPOINT((0.4 0.4),(2.9 2.9))', 1));
SELECT ST_AsText(ST_Difference('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 'LINESTRING(-1.2 2.2,5.3 1.8)', 1));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 1));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0.5));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', 0), 9);
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2.3 2.3,6 2,6 6,2 6,2.3 2.3))', -1), 9);
SELECT ST_AsText(ST_SymDifference('LINESTRING(0.2 0.2,3.8 3.9)', 'LINESTRING(0.1 3.9,4.2 0.1)', 1));
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((0.2 0.2),(1.4 1.4),(2.6 2.6))', 'MULTIPOINT((0.4 0.4),(2.9 2.9))', 1));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0.4 0.4,1.4 0.4,1.4 1.4,0.4 1.4,0.4 0.4))', 2));
SELECT ST_AsText(ST_Difference('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0.3 0.3,9.7 0.3,9.7 9.7,0.3 9.7,0.3 0.3))', 1));

-- Edges that nearly coincide, and points of intersection that are not exact.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((1 0,2 0,2 1,1.0000000000000002 1,1 0))'), 6);
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,3 1,0 2,0 0))', 'POLYGON((3 1,0 0.0000000001,0 2,3 1))'), 6);
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((10 0,20 0.0000000000001,20 10,10 10,10 0))'), 6);
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,10 0.0000001)', 'LINESTRING(0 0.00000005,10 0.00000005)'), 6);
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,7 3,3 7,0 0))', 'POLYGON((1 1,8 2,2 8,1 1))'), 6);
SELECT ST_AsText(ST_Intersection('POLYGON((0.1 0.1,0.7 0.3,0.3 0.7,0.1 0.1))', 'POLYGON((0.2 0.2,0.9 0.1,0.1 0.9,0.2 0.2))'), 6);
SELECT ST_AsText(ST_Union('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((1 0,2 0,2 1,1.0000000000000002 1,1 0))'), 6);
SELECT ST_AsText(ST_Union('POLYGON((0 0,3 1,0 2,0 0))', 'POLYGON((3 1,0 0.0000000001,0 2,3 1))'), 6);
SELECT ST_AsText(ST_Union('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((10 0,20 0.0000000000001,20 10,10 10,10 0))'), 6);
SELECT ST_AsText(ST_Union('LINESTRING(0 0,10 0.0000001)', 'LINESTRING(0 0.00000005,10 0.00000005)'), 6);
SELECT ST_AsText(ST_Union('POLYGON((0 0,7 3,3 7,0 0))', 'POLYGON((1 1,8 2,2 8,1 1))'), 6);
SELECT ST_AsText(ST_Union('POLYGON((0.1 0.1,0.7 0.3,0.3 0.7,0.1 0.1))', 'POLYGON((0.2 0.2,0.9 0.1,0.1 0.9,0.2 0.2))'), 6);
SELECT ST_AsText(ST_Difference('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((1 0,2 0,2 1,1.0000000000000002 1,1 0))'), 6);
SELECT ST_AsText(ST_Difference('POLYGON((0 0,3 1,0 2,0 0))', 'POLYGON((3 1,0 0.0000000001,0 2,3 1))'), 6);
SELECT ST_AsText(ST_Difference('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((10 0,20 0.0000000000001,20 10,10 10,10 0))'), 6);
SELECT ST_AsText(ST_Difference('LINESTRING(0 0,10 0.0000001)', 'LINESTRING(0 0.00000005,10 0.00000005)'), 6);
SELECT ST_AsText(ST_Difference('POLYGON((0 0,7 3,3 7,0 0))', 'POLYGON((1 1,8 2,2 8,1 1))'), 6);
SELECT ST_AsText(ST_Difference('POLYGON((0.1 0.1,0.7 0.3,0.3 0.7,0.1 0.1))', 'POLYGON((0.2 0.2,0.9 0.1,0.1 0.9,0.2 0.2))'), 6);
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,1 0,1 1,0 1,0 0))', 'POLYGON((1 0,2 0,2 1,1.0000000000000002 1,1 0))'), 6);
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,3 1,0 2,0 0))', 'POLYGON((3 1,0 0.0000000001,0 2,3 1))'), 6);
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((10 0,20 0.0000000000001,20 10,10 10,10 0))'), 6);
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 0,10 0.0000001)', 'LINESTRING(0 0.00000005,10 0.00000005)'), 6);
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,7 3,3 7,0 0))', 'POLYGON((1 1,8 2,2 8,1 1))'), 6);
SELECT ST_AsText(ST_SymDifference('POLYGON((0.1 0.1,0.7 0.3,0.3 0.7,0.1 0.1))', 'POLYGON((0.2 0.2,0.9 0.1,0.1 0.9,0.2 0.2))'), 6);

-- The union of an array, which is the aggregate function of PostGIS.
SELECT ST_AsText(ST_Union(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', 'POLYGON((10 0,12 0,12 2,10 2,10 0))']));
SELECT ST_AsText(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))']));
SELECT ST_AsText(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))']));
SELECT ST_AsText(ST_Union(['LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)', 'LINESTRING(0 0,4 0)']));
SELECT ST_AsText(ST_Union(['POINT(2 2)', 'POINT(1 1)', 'MULTIPOINT((2 2),(0 0))']));
SELECT ST_AsText(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,3 3)', 'POINT(2 1)']));
SELECT ST_AsText(ST_Union(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((1 0,3 0,3 2,1 2,1 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', 'POLYGON((3 0,5 0,5 2,3 2,3 0))', 'POLYGON((0 1,2 1,2 3,0 3,0 1))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))', 'POLYGON((2 1,4 1,4 3,2 3,2 1))', 'POLYGON((3 1,5 1,5 3,3 3,3 1))']));
SELECT ST_AsText(ST_Union(['POINT EMPTY']));
SELECT ST_AsText(ST_Union(['POINT EMPTY', 'LINESTRING EMPTY']));
SELECT ST_AsText(ST_Union(['POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))']));
SELECT ST_AsText(ST_Union([NULL, 'POINT(1 1)']));
SELECT ST_AsText(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))', NULL, 'POLYGON((2 2,6 2,6 6,2 6,2 2))']));
SELECT ST_AsText(ST_Union(CAST([] AS Array(String))));
SELECT ST_AsText(ST_Union(CAST([NULL] AS Array(Nullable(String)))));
SELECT ST_AsText(ST_Union(['POLYGON((0.2 0.2,4 0,4 4,0 4,0.2 0.2))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'], 1));
SELECT ST_AsText(ST_Union(['LINESTRING(0.2 0.2,3.8 3.9)', 'LINESTRING(0.1 3.9,4.2 0.1)'], 1));

-- The union of the elements of a geometry.
SELECT ST_AsText(ST_UnaryUnion('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)),((10 10,12 10,12 12,10 12,10 10)))'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((2 0,4 0,4 2,2 2,2 0)))'));
SELECT ST_AsText(ST_UnaryUnion('POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_UnaryUnion('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))'));
SELECT ST_AsText(ST_UnaryUnion('MULTILINESTRING((0 0,4 4),(0 4,4 0))'));
SELECT ST_AsText(ST_UnaryUnion('LINESTRING(0 0,4 4,4 0,0 4)'));
SELECT ST_AsText(ST_UnaryUnion('MULTILINESTRING((0 0,4 0),(2 0,6 0))'));
SELECT ST_AsText(ST_UnaryUnion('LINESTRING(0 0,4 0)'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOINT((2 2),(1 1),(2 2))'));
SELECT ST_AsText(ST_UnaryUnion('POINT(1 1)'));
SELECT ST_AsText(ST_UnaryUnion('POINT EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('LINESTRING EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('POLYGON EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOLYGON EMPTY'));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOLYGON(((0.2 0.2,4 0,4 4,0 4,0.2 0.2)),((2 2,6 2,6 6,2 6,2 2)))', 1));
SELECT ST_AsText(ST_UnaryUnion('MULTILINESTRING((0.2 0.2,3.8 3.9),(0.1 3.9,4.2 0.1))', 1));
SELECT ST_AsText(ST_UnaryUnion('MULTIPOINT((0.2 0.2),(0.4 0.4),(2.6 2.6))', 1));

-- The noding of lines.
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4 4),(0 4,4 0))'));
SELECT ST_AsText(ST_Node('LINESTRING(0 0,4 4,4 0,0 4)'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4 0),(2 0,6 0))'));
SELECT ST_AsText(ST_Node('LINESTRING(0 0,4 4)'));
SELECT ST_AsText(ST_Node('LINESTRING(0 0,4 0,4 4,0 4,0 0)'));
SELECT ST_AsText(ST_Node('LINESTRING(0 0,10 0,5 0,5 5)'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,10 0),(5 -5,5 5),(0 5,10 -5))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4 0),(4 0,8 0))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4 0),(4 0,0 0),(1 0,3 0))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 1,3 1),(0 2,3 2),(1 0,1 3),(2 0,2 3))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(2 -2,2 6))'));
SELECT ST_AsText(ST_Node('LINESTRING EMPTY'));
SELECT ST_AsText(ST_Node('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,7 3),(0 3,7 0),(1 0,2 3))'), 9);

-- The polygons that lines bound.
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 4,0 4,0 0)', 'LINESTRING(0 0,4 4)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(0 0,4 4)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(1 1,3 1,3 3,1 3,1 1)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,4 0,4 4,0 0)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['MULTILINESTRING((0 0,4 0),(4 0,4 4),(4 4,0 4),(0 4,0 0),(4 0,8 0),(8 0,8 4),(8 4,4 4))'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(4 2,6 2)', 'POINT(9 9)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((5 5,7 5,7 7,5 7,5 5)))', 'LINESTRING(10 10,12 10,12 12,10 10)'])), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Polygonize(['LINESTRING(0 0,10 0,10 10,0 10,0 0)', 'LINESTRING(2 2,8 2,8 8,2 8,2 2)', 'LINESTRING(4 4,6 4,6 6,4 6,4 4)'])), ','), ')');

-- The area that lines bound.
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(4 4,6 4,6 6,4 6,4 4))'));
SELECT ST_AsText(ST_BuildArea('POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_BuildArea('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))'));
SELECT ST_AsText(ST_BuildArea('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,8 2,8 8,2 8,2 2)))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,4 0),(4 0,4 4),(4 4,0 4),(0 4,0 0),(4 0,8 0),(8 0,8 4),(8 4,4 4))'));
SELECT ST_AsText(ST_BuildArea('LINESTRING(0 0,4 0,4 4,0 4,0 0)'));
SELECT ST_AsText(ST_BuildArea('LINESTRING(0 0,4 0,4 4)'));
SELECT ST_AsText(ST_BuildArea('LINESTRING(0 0,4 0,4 4,0 4)'));
SELECT ST_AsText(ST_BuildArea('POINT(1 1)'));
SELECT ST_AsText(ST_BuildArea('MULTIPOINT((1 1),(2 2))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,5 2),(5 2,8 2,8 8,5 8),(5 8,2 8,2 2),(5 2,5 8))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,5 2),(5 2,8 2,8 8,5 8),(5 8,2 8,2 2),(5 2,5 8),(3 3,4 3,4 4,3 4,3 3))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,20 0,20 20,0 20,0 0),(2 2,18 2,18 18,2 18,2 2),(4 4,10 4),(10 4,16 4,16 16,10 16),(10 16,4 16,4 4),(10 4,10 16))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,20 0,20 20,0 20,0 0),(2 2,10 2),(10 2,18 2,18 18,10 18),(10 18,2 18,2 2),(10 2,10 18),(4 4,8 4,8 16,4 16,4 4),(5 5,7 5),(7 5,7 15,5 15),(5 15,5 5),(5 10,7 10))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 2,6 2,6 4,4 4))'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(3 3,4 3,4 4,3 4,3 3),(6 6,7 6,7 7,6 7,6 6))'));
SELECT ST_AsText(ST_BuildArea('POINT EMPTY'));
SELECT ST_AsText(ST_BuildArea('LINESTRING EMPTY'));
SELECT ST_AsText(ST_BuildArea('POLYGON EMPTY'));
SELECT ST_AsText(ST_BuildArea('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_BuildArea('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_BuildArea('MULTIPOLYGON EMPTY'));

-- The rounding to a grid that keeps the geometry valid.
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 1));
SELECT ST_AsText(ST_ReducePrecision('LINESTRING(0.12 0.18,1.26 2.74)', 0.5));
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0 0,4 0,4 1.6,6 1.6,6 0,10 0,10 4,6 4,6 2.4,4 2.4,4 4,0 4,0 0))', 1));
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0 0,0.2 0,0.2 0.2,0 0))', 1));
SELECT ST_AsText(ST_ReducePrecision('LINESTRING(0 0,0.1 0.1)', 1));
SELECT ST_AsText(ST_ReducePrecision('LINESTRING(0 0,0.2 0.2,3 3)', 1));
SELECT ST_AsText(ST_ReducePrecision('POINT(1.26 2.74)', 0.5));
SELECT ST_AsText(ST_ReducePrecision('POINT(1.26 2.74)', -0.5));
SELECT ST_AsText(ST_ReducePrecision('POINT(1.26 2.74)', 0));
SELECT ST_AsText(ST_ReducePrecision('POINT(1.26 2.74)', 0.01));
SELECT ST_AsText(ST_ReducePrecision('MULTIPOINT((0.1 0.1),(0.2 0.2),(1.7 1.2))', 1));
SELECT ST_AsText(ST_ReducePrecision('MULTILINESTRING((0.1 0.1,3.9 0.2),(0.2 0.4,0.3 0.1))', 1));
SELECT ST_AsText(ST_ReducePrecision('MULTIPOLYGON(((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1)),((10 10,10.2 10,10.2 10.2,10 10)))', 1));
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0 0,10 0,10 10,0 10,0 0),(4.4 4.4,5.4 4.4,5.4 5.4,4.4 5.4,4.4 4.4))', 2));
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0 0,10 0,10 10,0 10,0 0),(1.3 1.3,8.6 1.3,8.6 8.6,1.3 8.6,1.3 1.3))', 1));
SELECT ST_AsText(ST_ReducePrecision('POLYGON((0 0,4 0,4 4,0 4,0 0))', 3));
SELECT ST_AsText(ST_ReducePrecision('POLYGON EMPTY', 1));
SELECT ST_AsText(ST_ReducePrecision('POINT EMPTY', 1));
SELECT ST_AsText(ST_ReducePrecision('MULTILINESTRING EMPTY', 1));

-- The pieces of a geometry cut by another one.
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'LINESTRING(2 -1,2 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'POINT(1 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'POINT(1 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'POINT(0 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'MULTIPOINT((1 0),(3 0))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'MULTIPOINT((3 0),(9 9),(1 0),(2 0))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0,4 4)', 'POINT(4 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'POINT(4 4)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(-1 1,5 1)', 'MULTIPOLYGON(((0 0,1 0,1 4,0 4,0 0)),((3 0,4 0,4 4,3 4,3 0)))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,10 0)', 'MULTILINESTRING((2 -1,2 1),(7 1,7 -1),(5 0,5 3))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'LINESTRING(0 1,4 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'LINESTRING(0 -1,0 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(-1 2,5 2)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('MULTILINESTRING((0 0,4 0),(0 2,4 2))', 'LINESTRING(2 -1,2 5)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('MULTILINESTRING((0 0,4 0),(0 2,4 2))', 'POINT(1 2)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 -1,2 5)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(-1 -1,5 5)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(2 -1,2 2)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,3 1,3 3,1 3,1 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(5 0,5 4)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((2 -1,2 5),(-1 2,5 2))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,10 0,10 10,0 10,0 0),(4 4,6 4,6 6,4 6,4 4))', 'LINESTRING(5 -1,5 11)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((5 0,7 0,7 2,5 2,5 0)))', 'LINESTRING(-1 1,8 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1e-17 -1,1e-17 5)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4e-20 0,4e-20 4e-20,0 4e-20,0 0))', 'LINESTRING(2e-20 -1e-20,2e-20 5e-20)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING EMPTY', 'POINT(1 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('LINESTRING(0 0,4 0)', 'LINESTRING EMPTY')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING EMPTY')), ','), ')');

-- The common paths of lines.
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0,4 4)', 'MULTILINESTRING((1 0,3 0),(4 3,4 1))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0)', 'LINESTRING(2 -1,2 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0)', 'LINESTRING(0 1,4 1)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0)', 'LINESTRING(4 0,0 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0)', 'LINESTRING(1 0,6 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('MULTILINESTRING((0 0,4 0),(4 0,4 4),(0 2,6 2))', 'LINESTRING(6 2,3 2,3 0,0 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING(0 4,0 0,4 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING(0 0,10 0)', 'MULTILINESTRING((1 0,2 0),(5 0,3 0),(8 0,9 0))')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('LINESTRING EMPTY', 'LINESTRING(0 0,4 0)')), ','), ')');
SELECT concat('GEOMETRYCOLLECTION(', arrayStringConcat(arrayMap(g -> ST_AsText(g), ST_SharedPaths('MULTILINESTRING EMPTY', 'LINESTRING EMPTY')), ','), ')');

-- NULL arguments, and the second name of the symmetric difference.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_Intersection(CAST(NULL AS Nullable(String)), 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 1));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_Difference(CAST(NULL AS Nullable(String)), 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_UnaryUnion(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_Node(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_BuildArea(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_ReducePrecision(CAST(NULL AS Nullable(String)), 1));
SELECT ST_AsText(ST_SymmetricDifference('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)'));


-- The queries that PostGIS cannot run, or answers in another way.


-- The types of the results: they depend on the data, so they are `Geometry` for the arguments of every type.
SELECT toTypeName(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')), toTypeName(ST_Intersection(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), toTypeName(ST_Intersection(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'), 1)), toTypeName(ST_Intersection(CAST((1, 2) AS Point), CAST((1, 2) AS Point)));
SELECT toTypeName(ST_Union(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), toTypeName(ST_Union([readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))')])), toTypeName(ST_Union(['POLYGON((0 0,4 0,4 4,0 4,0 0))'], 1)), toTypeName(ST_Difference(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTLineString('LINESTRING(-1 1,5 1)'))), toTypeName(ST_SymDifference(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'), 1)), toTypeName(ST_UnaryUnion(readWKTMultiPolygon('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((4 0,8 0,8 1,4 1,4 0)))'))), toTypeName(ST_Node(readWKTLineString('LINESTRING(-1 1,5 1)'))), toTypeName(ST_BuildArea(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(ST_ReducePrecision(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), 1));
SELECT toTypeName(ST_Polygonize(['POLYGON((0 0,4 0,4 4,0 4,0 0))'])), toTypeName(ST_Polygonize([readWKTLineString('LINESTRING(-1 1,5 1)')])), toTypeName(ST_Split('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), toTypeName(ST_Split(readWKTLineString('LINESTRING(-1 1,5 1)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), toTypeName(ST_SharedPaths('LINESTRING(-1 1,5 1)', 'LINESTRING(-1 1,5 1)')), toTypeName(ST_SharedPaths(readWKTLineString('LINESTRING(-1 1,5 1)'), readWKT('LINESTRING(-1 1,5 1)')));

-- The names of ClickHouse, and the geometry data types as arguments.
SELECT ST_AsText(intersectionCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), ST_AsText(intersectionCartesian(readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTLineString('LINESTRING(-1 1,5 1)'))), ST_AsText(intersectionCartesian(readWKTLineString('LINESTRING(-1 1,5 1)'), 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 1));
SELECT ST_AsText(unionCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), ST_AsText(unionCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('POLYGON((2 2,6 2,6 6,2 6,2 2))'), 1)), ST_AsText(unionCartesian([readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')])), ST_AsText(unionCartesian([readWKT('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKT('LINESTRING(1 1,3 3)')], 1));
SELECT ST_AsText(differenceCartesian(readWKTLineString('LINESTRING(-1 1,5 1)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), ST_AsText(differenceCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'), 1)), ST_AsText(symDifferenceCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), ST_AsText(symDifferenceCartesian(readWKTMultiPoint('MULTIPOINT((0 0),(1 1))'), CAST((1, 1) AS Point), 1));
SELECT ST_AsText(unaryUnionCartesian(readWKTMultiPolygon('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((4 0,8 0,8 1,4 1,4 0)))'))), ST_AsText(unaryUnionCartesian(readWKTMultiLineString('MULTILINESTRING((0 0,4 4),(0 4,4 0))'), 1)), ST_AsText(nodeLines(readWKTMultiLineString('MULTILINESTRING((0 0,4 4),(0 4,4 0))'))), ST_AsText(nodeLines(CAST([(0, 0), (4, 4), (4, 0), (0, 4)] AS LineString)));
SELECT ST_AsText(buildArea(readWKTMultiLineString('MULTILINESTRING((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))'))), ST_AsText(buildArea(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), ST_AsText(buildArea(readWKTLineString('LINESTRING(0 0,4 0,4 4)'))), ST_AsText(buildArea(CAST((1, 2) AS Point)));
SELECT ST_AsText(reducePrecision(readWKTPolygon('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))'), 1)), ST_AsText(reducePrecision(CAST((1.26, 2.74) AS Point), 0.5)), ST_AsText(reducePrecision(readWKTPolygon('POLYGON((0 0,4 0,4 1.6,6 1.6,6 0,10 0,10 4,6 4,6 2.4,4 2.4,4 4,0 4,0 0))'), 1));
SELECT arrayMap(g -> ST_AsText(g), polygonize([readWKTLineString('LINESTRING(0 0,4 0,4 4,0 4,0 0)'), readWKTLineString('LINESTRING(1 1,3 1,3 3,1 3,1 1)')])), arrayMap(g -> ST_AsText(g), polygonize([readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))')]));
SELECT arrayMap(g -> ST_AsText(g), geometrySplit(readWKTLineString('LINESTRING(-1 1,5 1)'), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))), arrayMap(g -> ST_AsText(g), geometrySplit(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTLineString('LINESTRING(2 -1,2 5)'))), arrayMap(g -> ST_AsText(g), geometrySplit(readWKTLineString('LINESTRING(0 0,4 0)'), CAST((1, 0) AS Point)));
SELECT arrayMap(g -> ST_AsText(g), sharedPaths(readWKTLineString('LINESTRING(0 0,4 0,4 4)'), readWKTMultiLineString('MULTILINESTRING((1 0,3 0),(4 3,4 1))'))), arrayMap(g -> ST_AsText(g), sharedPaths(readWKT('LINESTRING(0 0,4 0)'), 'LINESTRING(2 -1,2 1)'));

-- A ring: its direction does not matter, and a ring that is not closed is taken as closed.
SELECT ST_AsText(ST_Intersection(CAST([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)] AS Ring), CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon))), ST_AsText(ST_Intersection(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'))), ST_AsText(ST_Union(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring), CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon))), ST_AsText(ST_Difference(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring), CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon))), ST_AsText(ST_SymDifference(CAST([(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)] AS Ring), CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon)));
SELECT ST_AsText(ST_UnaryUnion(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring))), ST_AsText(ST_Union(CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon), 'POLYGON EMPTY')), ST_AsText(ST_BuildArea(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring))), ST_AsText(ST_ReducePrecision(CAST([[(2, 2), (6, 2), (6, 6), (2, 6)]] AS Polygon), 4)), arrayMap(g -> ST_AsText(g), ST_Polygonize([CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring)])), arrayMap(g -> ST_AsText(g), ST_Split(CAST([(0, 0), (0, 4), (4, 4), (4, 0)] AS Ring), 'LINESTRING(2 -1,2 5)'));

-- Arguments that are not constants. One side is a constant: the rows that are apart from its envelope are answered without the overlay, and must be the same as with it.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon))) FROM numbers(4);
SELECT ST_AsText(ST_Intersection(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'))) FROM numbers(4);
SELECT ST_AsText(ST_Intersection(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), 'POLYGON((0 0,4 0,4 4,0 4,0 0))', -1)), ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), 2)) FROM numbers(4);
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']))), ST_AsText(ST_Intersection(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']), 'POLYGON((0 0,4 0,4 4,0 4,0 0))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 4)', arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']))), ST_AsText(ST_Intersection(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']), 'LINESTRING(0 0,4 4)'));
SELECT ST_AsText(ST_Intersection('MULTIPOINT((1 1),(3 3))', arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']))), ST_AsText(ST_Intersection(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']), 'MULTIPOINT((1 1),(3 3))'));
SELECT ST_AsText(ST_Intersection('LINESTRING EMPTY', arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']))), ST_AsText(ST_Intersection(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']), 'LINESTRING EMPTY'));
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon))), ST_AsText(ST_Difference('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon))), ST_AsText(ST_Difference(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), ST_AsText(ST_SymDifference(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 1)) FROM numbers(4);

-- No side is a constant.
SELECT ST_AsText(ST_Intersection(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), CAST([[(number, number), (number + 4, number), (number + 4, number + 4), (number, number + 4), (number, number)]] AS Polygon))), ST_AsText(ST_Union(CAST([[(number, number), (number + 4, number), (number + 4, number + 4), (number, number + 4), (number, number)]] AS Polygon), CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon))) FROM numbers(4);
SELECT ST_AsText(ST_UnaryUnion(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']))), ST_AsText(ST_ReducePrecision(arrayJoin(['POINT(1 1)', 'POINT(9 9)', 'MULTIPOINT((1 1),(9 9))', 'LINESTRING(-1 1,5 1)', 'LINESTRING(7 7,9 9)', 'MULTILINESTRING((7 7,9 9),(8 0,8 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 'POLYGON((7 7,9 7,9 9,7 9,7 7))', 'MULTIPOLYGON(((7 7,9 7,9 9,7 9,7 7)),((5 5,6 5,6 6,5 6,5 5)))', 'POLYGON EMPTY', 'POINT EMPTY', 'MULTILINESTRING EMPTY']), 2));
SELECT ST_AsText(ST_Node(arrayJoin(['LINESTRING(0 0,4 4,4 0,0 4)', 'MULTILINESTRING((0 0,4 0),(2 0,6 0))', 'LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING EMPTY']))), ST_AsText(ST_BuildArea(arrayJoin(['LINESTRING(0 0,4 4,4 0,0 4)', 'MULTILINESTRING((0 0,4 0),(2 0,6 0))', 'LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING EMPTY']))), arrayMap(g -> ST_AsText(g), ST_Polygonize([arrayJoin(['LINESTRING(0 0,4 4,4 0,0 4)', 'MULTILINESTRING((0 0,4 0),(2 0,6 0))', 'LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING EMPTY'])]));
SELECT arrayMap(g -> ST_AsText(g), ST_Split(arrayJoin(['LINESTRING(0 0,4 4,4 0,0 4)', 'MULTILINESTRING((0 0,4 0),(2 0,6 0))', 'LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING EMPTY']), 'LINESTRING(1 -1,1 5)')), arrayMap(g -> ST_AsText(g), ST_SharedPaths(arrayJoin(['LINESTRING(0 0,4 4,4 0,0 4)', 'MULTILINESTRING((0 0,4 0),(2 0,6 0))', 'LINESTRING(0 0,4 0,4 4,0 4,0 0)', 'LINESTRING EMPTY']), 'LINESTRING(6 0,0 0)'));
SELECT arrayMap(g -> ST_AsText(g), ST_Split(CAST([[(number * 3, 1), (number * 3 + 2, 1), (number * 3 + 2, 3), (number * 3, 3), (number * 3, 1)]] AS Polygon), 'LINESTRING(4 -1,4 5)')) FROM numbers(3);

-- NULL in a column, and the NULL elements of an array.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', g)), ST_AsText(ST_Union(g, 'POLYGON((0 0,4 0,4 4,0 4,0 0))')), ST_AsText(ST_UnaryUnion(g)), ST_AsText(ST_BuildArea(g)), arrayMap(x -> ST_AsText(x), ST_Split(g, 'LINESTRING(4 0,4 9)')) FROM (SELECT CAST(if(number = 1, NULL, 'POLYGON((2 2,6 2,6 6,2 6,2 2))') AS Nullable(String)) AS g FROM numbers(3));
SELECT ST_AsText(ST_Union([g, 'POLYGON((0 0,4 0,4 4,0 4,0 0))'])), arrayMap(x -> ST_AsText(x), ST_Polygonize([g, 'LINESTRING(0 0,1 0,1 1,0 0)'])) FROM (SELECT CAST(if(number = 1, NULL, 'POLYGON((2 2,6 2,6 6,2 6,2 2))') AS Nullable(String)) AS g FROM numbers(3));
SELECT ST_AsText(ST_Union(CAST([] AS Array(Polygon)))), ST_AsText(ST_Union(CAST([NULL, NULL] AS Array(Nullable(String))), 1)), ST_Polygonize(CAST([] AS Array(String))), ST_Polygonize(['LINESTRING(0 0,1 1)']), ST_Polygonize(['POINT(1 1)']);

-- The aggregate functions of PostGIS: the function of an array after `groupArray`.
SELECT ST_AsText(ST_Union(groupArray(g))), ST_AsText(unionCartesian(groupArray(g), 4)) FROM (SELECT arrayJoin(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', 'POLYGON((10 0,12 0,12 2,10 2,10 0))']) AS g);
SELECT ST_AsText(ST_Union(groupArray(g))) FROM (SELECT arrayJoin(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', 'POLYGON((10 0,12 0,12 2,10 2,10 0))']) AS g) WHERE g = '';
SELECT ST_AsText(ST_MemUnion(groupArray(g))), ST_AsText(ST_MemUnion(['POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'])) FROM (SELECT arrayJoin(['POLYGON((0 0,2 0,2 2,0 2,0 0))', 'POLYGON((2 0,4 0,4 2,2 2,2 0))', 'POLYGON((10 0,12 0,12 2,10 2,10 0))']) AS g);
SELECT arrayMap(g -> ST_AsText(g), ST_Polygonize(groupArray(g))) FROM (SELECT arrayJoin(['LINESTRING(0 0,4 0)', 'LINESTRING(4 0,4 4)', 'LINESTRING(4 4,0 4)', 'LINESTRING(0 4,0 0)', 'LINESTRING(0 0,4 4)']) AS g);
SELECT k, ST_AsText(ST_Union(groupArray(g))) FROM (SELECT number % 2 AS k, CAST([[(number, 0), (number + 2, 0), (number + 2, 2), (number, 2), (number, 0)]] AS Polygon) AS g FROM numbers(6)) GROUP BY k ORDER BY k;

-- Where PostGIS returns a collection of geometries of different dimensions: the intersection is its parts of the highest dimension, and the other operations are refused.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((4 0,8 0,8 1,4 1,4 0)))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((2 2,6 2),(4 0,4 3),(-1 4,0 4))'));
SELECT ST_AsText(ST_Intersection('LINESTRING(0 0,4 0,4 4)', 'MULTILINESTRING((1 0,3 0),(4 2,6 2))'));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOLYGON(((4 0,8 0,8 4,4 4,4 0)),((0 4,-4 4,-4 8,0 4)))'));
SELECT ST_AsText(ST_Union('POINT(1 1)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('POINT(1 1)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'POINT(3 3)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('LINESTRING(0 2,6 2)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POINT(1 1)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOINT((1 1),(3 3),(9 9))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'POINT(3 3)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('LINESTRING(0 2,6 2)', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTILINESTRING((0 1,6 1),(3 -1,3 5))', 'MULTIPOLYGON(((3 -1,5 -1,5 1,3 1,3 -1)),((1 3,3 3,3 5,1 5,1 3)))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTIPOINT((1 1),(3 2),(5 5))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'LINESTRING(1 1,5 5)')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('MULTIPOLYGON(((2 2,6 2,6 6,2 6,2 2)),((7 7,9 7,9 9,7 9,7 7)))', 'MULTILINESTRING((1 0,1 6),(0 3,6 3))')); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_Union('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 'LINESTRING(-1.2 2.2,5.3 1.8)', 1)); -- { serverError NOT_IMPLEMENTED }
SELECT ST_AsText(ST_SymDifference('POLYGON((0.1 0.1,3.9 0.2,4.2 3.8,0.2 4.1,0.1 0.1))', 'LINESTRING(-1.2 2.2,5.3 1.8)', 1)); -- { serverError NOT_IMPLEMENTED }

-- Repeated points of lines are removed by the noding. PostGIS keeps them in a line that crosses nothing, and returns a line of one point for a line that ends with a repeated point.
SELECT ST_AsText(ST_Node('LINESTRING(0 0,0 0,4 0,4 0)')), ST_AsText(ST_Node('LINESTRING(0 0,4 0,4 0,8 0)'));

-- Coordinates of extreme magnitudes are moved to the usual ones and back, so the results are the ones of the same geometries of a usual size. PostGIS reports errors or returns other geometries for many of such ones.
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4e300 0,4e300 4e300,0 4e300,0 0))', 'POLYGON((2e300 2e300,6e300 2e300,6e300 6e300,2e300 6e300,2e300 2e300))')), ST_AsText(ST_Union('POLYGON((0 0,4e300 0,4e300 4e300,0 4e300,0 0))', 'POLYGON((2e300 2e300,6e300 2e300,6e300 6e300,2e300 6e300,2e300 2e300))')), ST_AsText(ST_Difference('POLYGON((0 0,4e300 0,4e300 4e300,0 4e300,0 0))', 'POLYGON((2e300 2e300,6e300 2e300,6e300 6e300,2e300 6e300,2e300 2e300))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4e300 4e300),(0 4e300,4e300 0))')), ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,4e300 0,4e300 4e300,0 4e300,0 0),(1e300 1e300,3e300 1e300,3e300 3e300,1e300 3e300,1e300 1e300))')), ST_AsText(ST_UnaryUnion('MULTILINESTRING((0 0,4e300 4e300),(0 4e300,4e300 0))'));
SELECT arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4e300 0,4e300 4e300,0 4e300,0 0))', 'LINESTRING(2e300 -1e300,2e300 5e300)')), arrayMap(g -> ST_AsText(g), ST_Polygonize(['MULTILINESTRING((0 0,4e300 0,4e300 4e300,0 4e300,0 0),(1e300 1e300,3e300 1e300,3e300 3e300,1e300 3e300,1e300 1e300))']));
SELECT ST_AsText(ST_Intersection('POLYGON((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0))', 'POLYGON((2e-300 2e-300,6e-300 2e-300,6e-300 6e-300,2e-300 6e-300,2e-300 2e-300))')), ST_AsText(ST_Union('POLYGON((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0))', 'POLYGON((2e-300 2e-300,6e-300 2e-300,6e-300 6e-300,2e-300 6e-300,2e-300 2e-300))')), ST_AsText(ST_Difference('POLYGON((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0))', 'POLYGON((2e-300 2e-300,6e-300 2e-300,6e-300 6e-300,2e-300 6e-300,2e-300 2e-300))'));
SELECT ST_AsText(ST_Node('MULTILINESTRING((0 0,4e-300 4e-300),(0 4e-300,4e-300 0))')), ST_AsText(ST_BuildArea('MULTILINESTRING((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0),(1e-300 1e-300,3e-300 1e-300,3e-300 3e-300,1e-300 3e-300,1e-300 1e-300))')), ST_AsText(ST_UnaryUnion('MULTILINESTRING((0 0,4e-300 4e-300),(0 4e-300,4e-300 0))'));
SELECT arrayMap(g -> ST_AsText(g), ST_Split('POLYGON((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0))', 'LINESTRING(2e-300 -1e-300,2e-300 5e-300)')), arrayMap(g -> ST_AsText(g), ST_Polygonize(['MULTILINESTRING((0 0,4e-300 0,4e-300 4e-300,0 4e-300,0 0),(1e-300 1e-300,3e-300 1e-300,3e-300 3e-300,1e-300 3e-300,1e-300 1e-300))']));

-- Larger geometries: the union of 1000 squares that overlap by pairs is one polygon, and the lines of a grid of 30 by 30 cells, cut where they cross, bound 900 polygons.
SELECT ST_NPoints(ST_Union(groupArray(g))) FROM (SELECT CAST([[(number, 0), (number + 2, 0), (number + 2, 2), (number, 2), (number, 0)]] AS Polygon) AS g FROM numbers(1000));
SELECT length(ST_Polygonize([ST_Node(CAST(arrayConcat(arrayMap(i -> [(i, 0), (i, 30)], range(31)), arrayMap(i -> [(0, i), (30, i)], range(31))) AS MultiLineString))])), ST_NumGeometries(ST_Node(CAST(arrayConcat(arrayMap(i -> [(i, 0), (i, 30)], range(31)), arrayMap(i -> [(0, i), (30, i)], range(31))) AS MultiLineString)));

-- Exceptions.
SELECT ST_Node('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Node('POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SharedPaths('LINESTRING(-1 1,5 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split('POINT(1 1)', 'LINESTRING(-1 1,5 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split('LINESTRING(0 0,4 0)', 'LINESTRING(1 0,3 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', nan); -- { serverError BAD_ARGUMENTS }
SELECT ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', inf); -- { serverError BAD_ARGUMENTS }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST([(0, 0), (inf, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Intersection(CAST([(0, 0), (nan, 1)] AS LineString), 'POLYGON((0 0,4 0,4 4,0 4,0 0))') FROM numbers(2); -- { serverError BAD_ARGUMENTS }
SELECT ST_Union([CAST([(0, 0), (1, inf)] AS LineString)]); -- { serverError BAD_ARGUMENTS }
SELECT ST_UnaryUnion(CAST([(0, 0), (1, inf)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Node(CAST([(0, 0), (1, nan)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_BuildArea(CAST([(0, 0), (1, inf), (1, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Polygonize([CAST([(0, 0), (1, inf), (1, 1)] AS LineString)]); -- { serverError BAD_ARGUMENTS }
SELECT ST_ReducePrecision(CAST([(0, 0), (1, inf)] AS LineString), 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Split(CAST([(0, 0), (inf, 1)] AS LineString), 'POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_SharedPaths('LINESTRING(-1 1,5 1)', CAST([(0, 0), (inf, 1)] AS LineString)); -- { serverError BAD_ARGUMENTS }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'GEOMETRYCOLLECTION(POINT(1 1))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 0,1'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Intersection('POLYGON((0 0,4 0,4 4,0 4,0 0))', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Union('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Polygonize('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_ReducePrecision('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Split('POLYGON((0 0,4 0,4 4,0 4,0 0))'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
