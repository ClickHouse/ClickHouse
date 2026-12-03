-- The functions of the relation family: the DE-9IM matrix of two geometries (`ST_Relate`), the spatial predicates
-- (`ST_Intersects`, `ST_Contains`, ...), `ST_RelateMatch`, `ST_IsSimple`, `ST_IsRing`.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7.
-- The matrix for every pair of the types.
SELECT ST_Relate('POINT(2 2)', 'POINT(2 2)');
SELECT ST_Relate('POINT(2 2)', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('POINT(2 2)', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('POINT(2 2)', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('POINT(2 2)', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('POINT(2 2)', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'POINT(2 2)');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('MULTIPOINT((2 2),(4 4),(9 9))', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'POINT(2 2)');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'POINT(2 2)');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('MULTILINESTRING((0 4,4 0),(4 4,8 4))', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'POINT(2 2)');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'POINT(2 2)');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'MULTIPOINT((2 2),(4 4),(9 9))');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'LINESTRING(0 0,4 4)');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'MULTILINESTRING((0 4,4 0),(4 4,8 4))');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT ST_Relate('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', 'MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))');
-- A polygon with a hole, a closed line, lines that overlap or touch.
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POINT(5 5)');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POINT(3 5)');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'LINESTRING(4 5,6 5)');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'LINESTRING(1 5,9 5)');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((3 3,7 3,7 7,3 7,3 3))');
SELECT ST_Relate('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((2 2,8 2,8 8,2 8,2 2))');
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)');
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'LINESTRING(0 0,2 0)');
SELECT ST_Relate('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,6 0)');
SELECT ST_Relate('LINESTRING(0 0,4 0)', 'LINESTRING(2 0,2 5)');
SELECT ST_Relate('LINESTRING(0 0,4 0,4 4)', 'LINESTRING(4 4,4 0,0 0)');
SELECT ST_Relate('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,8 4,8 8,4 8,4 4))');
-- Every predicate for pairs that tell the predicates apart.
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((1 1,3 1,3 3,1 3,1 1))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((0 1,3 1,3 3,0 3,0 1))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 4,4 0,0 0,0 4,4 4))');
SELECT ST_Intersects('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Disjoint('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Contains('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Within('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Covers('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_CoveredBy('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Touches('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Crosses('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Overlaps('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Equals('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_ContainsProperly('LINESTRING(-1 2,5 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'LINESTRING(0 0,4 0)');
SELECT ST_Intersects('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Disjoint('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Contains('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Within('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Covers('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_CoveredBy('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Touches('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Crosses('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Overlaps('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Equals('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_ContainsProperly('POINT(2 2)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)');
SELECT ST_Intersects('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Disjoint('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Contains('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Within('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Covers('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_CoveredBy('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Touches('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Crosses('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Overlaps('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Equals('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_ContainsProperly('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)');
SELECT ST_Intersects('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Disjoint('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Contains('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Within('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Covers('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_CoveredBy('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Touches('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Crosses('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Overlaps('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Equals('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_ContainsProperly('LINESTRING(0 0,4 4)', 'LINESTRING(2 2,6 6)');
SELECT ST_Intersects('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Disjoint('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Contains('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Within('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Covers('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_CoveredBy('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Touches('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Crosses('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Overlaps('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Equals('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_ContainsProperly('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)');
SELECT ST_Intersects('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Disjoint('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Contains('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Within('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Covers('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_CoveredBy('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Touches('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Crosses('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Overlaps('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Equals('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_ContainsProperly('LINESTRING(0 0,2 2,4 4)', 'LINESTRING(4 4,0 0)');
SELECT ST_Intersects('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Disjoint('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Contains('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Within('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Covers('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_CoveredBy('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Touches('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Crosses('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Overlaps('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Equals('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_ContainsProperly('MULTIPOINT((0 0),(1 1))', 'MULTIPOINT((1 1),(2 2))');
SELECT ST_Intersects('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Disjoint('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Contains('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Within('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Covers('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_CoveredBy('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Touches('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Crosses('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Overlaps('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Equals('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_ContainsProperly('MULTIPOINT((0 0),(2 2),(5 5))', 'LINESTRING(0 0,4 4)');
SELECT ST_Intersects('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Disjoint('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Contains('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Within('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Covers('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_CoveredBy('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Touches('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Crosses('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Overlaps('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Equals('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_ContainsProperly('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)),((3 3,5 3,5 5,3 5,3 3)))', 'MULTIPOINT((1 1),(4 4))');
SELECT ST_Intersects('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Disjoint('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Contains('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Within('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Covers('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_CoveredBy('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Touches('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Crosses('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Overlaps('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_Equals('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
SELECT ST_ContainsProperly('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))');
-- The matrix against a pattern.
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', 'T*****FF*');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(4 2)', 'T*****FF*');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', '2*2***2**');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', '1********');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', '212101212');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((2 2,6 2,6 6,2 6,2 2))', '*********');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))', 'FF*F1****');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POLYGON((4 0,8 0,8 4,4 4,4 0))', 'FF*F0****');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', 't*****ff*');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)', '0********');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(0 4,4 0)', 'T*******F');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', 'T*****FF*2');
SELECT ST_Relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', 'T*****FF*0');
-- The matrix with a boundary node rule: 1 is the default (an end of an odd number of lines), 2 every end,
-- 3 an end of two lines or more, 4 an end of exactly one line.
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', 1);
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', 2);
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', 3);
SELECT ST_Relate('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', 4);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0))', 'POINT(2 2)', 1);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0))', 'POINT(2 2)', 2);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0))', 'POINT(2 2)', 3);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0))', 'POINT(2 2)', 4);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0),(2 2,2 5))', 'POINT(2 2)', 1);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0),(2 2,2 5))', 'POINT(2 2)', 2);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0),(2 2,2 5))', 'POINT(2 2)', 3);
SELECT ST_Relate('MULTILINESTRING((0 0,2 2),(2 2,4 0),(2 2,2 5))', 'POINT(2 2)', 4);
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)', 1);
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)', 2);
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)', 3);
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'LINESTRING(4 4,8 0)', 4);
-- A matrix against a pattern.
SELECT ST_RelateMatch('212101212', 'T*T***T**');
SELECT ST_RelateMatch('212101212', 'T*F**FFF*');
SELECT ST_RelateMatch('212101212', '212101212');
SELECT ST_RelateMatch('212101212', '*********');
SELECT ST_RelateMatch('212101212', '2*2*0*2*2');
SELECT ST_RelateMatch('212101212', '2*2*1*2*2');
SELECT ST_RelateMatch('FF1FF0102', 'FF*FF****');
SELECT ST_RelateMatch('0FFFFFFF2', 'T********');
SELECT ST_RelateMatch('FFFFFFFF2', 'T********');
SELECT ST_RelateMatch('0FFFFFFF2', '1FFFFFFF2');
SELECT ST_RelateMatch('212101212', 't*t***t**');
-- Simple geometries: no point of them is passed twice, except the ends of lines.
SELECT ST_IsSimple('POINT(1 1)');
SELECT ST_IsSimple('MULTIPOINT((1 1),(2 2))');
SELECT ST_IsSimple('MULTIPOINT((1 1),(2 2),(1 1))');
SELECT ST_IsSimple('LINESTRING(0 0,4 4,4 0)');
SELECT ST_IsSimple('LINESTRING(0 0,4 4,4 0,0 4)');
SELECT ST_IsSimple('LINESTRING(0 0,4 0,4 4,0 0)');
SELECT ST_IsSimple('LINESTRING(0 0,4 0,2 0)');
SELECT ST_IsSimple('LINESTRING(0 0,4 4,4 0,0 4,0 0)');
SELECT ST_IsSimple('LINESTRING(0 0,2 0,2 2,1 0)');
SELECT ST_IsSimple('LINESTRING(0 0,2 0,2 2,0 2,0 0,2 0)');
SELECT ST_IsSimple('MULTILINESTRING((0 0,2 2),(2 2,4 0))');
SELECT ST_IsSimple('MULTILINESTRING((0 0,4 4),(0 4,4 0))');
SELECT ST_IsSimple('MULTILINESTRING((0 0,4 0),(2 0,2 3))');
SELECT ST_IsSimple('MULTILINESTRING((0 0,4 0,4 4,0 0),(4 0,6 0))');
SELECT ST_IsSimple('POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_IsSimple('POLYGON((0 0,4 4,4 0,0 4,0 0))');
SELECT ST_IsSimple('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))');
SELECT ST_IsSimple('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((2 2,3 2,3 3,2 3,2 2)))');
-- Rings: lines that are closed and simple.
SELECT ST_IsRing('LINESTRING(0 0,4 0,4 4,0 0)');
SELECT ST_IsRing('LINESTRING(0 0,4 0,4 4)');
SELECT ST_IsRing('LINESTRING(0 0,4 4,4 0,0 4,0 0)');
SELECT ST_IsRing('LINESTRING(0 0,4 0,4 4,0 4,0 0)');
SELECT ST_IsRing('LINESTRING(0 0,4 0,0 0)');
SELECT ST_IsRing('LINESTRING(0 0,4 0,4 4,0 0,4 0,4 4,0 0)');
-- Empty geometries.
SELECT ST_Relate('POLYGON EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Relate('LINESTRING(0 0,4 4)', 'POINT EMPTY');
SELECT ST_Relate('POINT(1 1)', 'MULTIPOLYGON EMPTY');
SELECT ST_Relate('LINESTRING EMPTY', 'MULTIPOINT EMPTY');
SELECT ST_Relate('POINT EMPTY', 'POINT EMPTY', 'FFFFFFFF2');
SELECT ST_Relate('POINT EMPTY', 'LINESTRING(0 0,4 4)', 2);
SELECT ST_Intersects('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Disjoint('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Contains('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Within('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Covers('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_CoveredBy('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Touches('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Crosses('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Overlaps('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Equals('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_ContainsProperly('POLYGON EMPTY', 'POLYGON EMPTY');
SELECT ST_Intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Disjoint('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Within('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Covers('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_CoveredBy('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Touches('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Crosses('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Overlaps('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Equals('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_ContainsProperly('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT EMPTY');
SELECT ST_Intersects('MULTILINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Disjoint('MULTILINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Within('MULTILINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_Equals('MULTILINESTRING EMPTY', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
SELECT ST_IsSimple('POINT EMPTY');
SELECT ST_IsSimple('MULTIPOINT EMPTY');
SELECT ST_IsSimple('LINESTRING EMPTY');
SELECT ST_IsSimple('MULTILINESTRING EMPTY');
SELECT ST_IsSimple('POLYGON EMPTY');
SELECT ST_IsSimple('MULTIPOLYGON EMPTY');
SELECT ST_IsRing('LINESTRING EMPTY');
-- NULL.
SELECT ST_Intersects(NULL, 'POINT(1 1)');
SELECT ST_Contains('POLYGON((0 0,4 0,4 4,0 4,0 0))', NULL);
SELECT ST_Relate('POINT(1 1)', NULL);
SELECT ST_Relate('POINT(1 1)', 'POINT(1 1)', NULL);
SELECT ST_RelateMatch(NULL, 'T********');
SELECT ST_IsSimple(NULL);
SELECT ST_IsRing(NULL);
-- The names are not case-sensitive.
SELECT st_intersects('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)');
SELECT ST_CONTAINSPROPERLY('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)');
SELECT st_relate('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)');
SELECT St_RelateMatch('0FFFFFFF2', '0FFFFFFF2');
SELECT st_issimple('LINESTRING(0 0,4 4,4 0,0 4)');
SELECT ST_ISRING('LINESTRING(0 0,4 0,4 4,0 0)');
-- A constant geometry and a column of geometries: the constant is prepared once and used for every row.
-- The points of a grid in a constant polygon, and the other way round.
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Contains('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')'));
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Covers('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')'));
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Touches('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')'));
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Disjoint('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')'));
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Within(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Intersects(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((1 1,5 1,5 5,1 5,1 1))');
SELECT sum(ST_Contains('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')'))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Within(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Contains('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')')) SETTINGS max_block_size = 5;
SELECT count() FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) WHERE ST_Within(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((1 1,5 1,5 5,1 5,1 1))') SETTINGS max_block_size = 3;
-- Squares of a grid against a constant polygon: every predicate, the constant first.
SELECT sum(ST_Intersects('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Disjoint('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Contains('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Within('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Covers('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_CoveredBy('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Touches('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Crosses('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Overlaps('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Equals('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_ContainsProperly('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
-- The constant second.
SELECT sum(ST_Within(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_CoveredBy(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Overlaps(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Touches(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Equals(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((3 3,5 3,5 5,3 5,3 3))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Equals('POLYGON((2 4,2 2,4 2,4 4,2 4))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
-- Lines of a grid against a constant polygon and a constant line.
SELECT sum(ST_Intersects('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Crosses(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Within(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Touches('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Crosses('LINESTRING(0 6,6 0)', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Crosses(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'LINESTRING(0 6,6 0)')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Touches(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'LINESTRING(0 3,6 3)')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Intersects(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'LINESTRING(0 3,6 3)')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) SETTINGS max_block_size = 4;
SELECT sum(ST_Overlaps('LINESTRING(2 1.5,4 2.5)', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Covers('LINESTRING(1 1,5 3)', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Equals(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'LINESTRING(4 3,2 2)')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
-- The matrix with a constant geometry.
SELECT sum(ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', concat('POINT(', toString(x), ' ', toString(y), ')')) = '0F2FF1FF2') FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((1 1,5 1,5 5,1 5,1 1))') = 'F0FFFF212') FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT uniqExact(ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT uniqExact(ST_Relate(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49)) SETTINGS max_block_size = 6;
SELECT sum(ST_Relate('POLYGON((1 1,5 1,5 5,1 5,1 1))', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'T*****FF*')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((1 1,5 1,5 5,1 5,1 1))', 'T*F**F***')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate('LINESTRING(0 3,6 3)', concat('POINT(', toString(x), ' ', toString(y), ')'), 2) = 'FF10F0FF2') FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT uniqExact(ST_Relate('LINESTRING(0 3,6 3)', concat('POINT(', toString(x), ' ', toString(y), ')'), 2)) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate(concat('POINT(', toString(x), ' ', toString(y), ')'), 'LINESTRING(1 1,5 1,5 5,1 5,1 1)', 2) = 'F0FFFF1F2') FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate(concat('POINT(', toString(x), ' ', toString(y), ')'), 'LINESTRING(1 1,5 1,5 5,1 5,1 1)', 1) = 'F0FFFF1F2') FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
-- No constant: two columns.
SELECT sum(ST_Intersects(concat('POINT(', toString(x), ' ', toString(y), ')'), format('LINESTRING(0 {0},6 {1})', toString(y), toString(x)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Touches(format('LINESTRING(0 {0},6 {1})', toString(y), toString(x)), concat('POINT(', toString(x), ' ', toString(y), ')'))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Crosses(format('LINESTRING(0 {0},6 {1})', toString(y), toString(x)), format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT uniqExact(ST_Relate(concat('POINT(', toString(x), ' ', toString(y), ')'), format('LINESTRING(0 {0},6 {1})', toString(y), toString(x)))) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
SELECT sum(ST_Relate(format('LINESTRING(0 {0},6 {1})', toString(y), toString(x)), format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), '0********')) FROM (SELECT number % 7 AS x, intDiv(number, 7) AS y FROM numbers(49));
-- A constant polygon of many vertices: its index is built after the first rows.
SELECT count() FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324)) WHERE ST_Contains('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', concat('POINT(', toString(x), ' ', toString(y), ')'));
SELECT count() FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324)) WHERE ST_Covers('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', concat('POINT(', toString(x), ' ', toString(y), ')')) SETTINGS max_block_size = 50;
SELECT sum(ST_Touches(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT sum(ST_Within(concat('POINT(', toString(x), ' ', toString(y), ')'), 'POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324)) SETTINGS max_block_size = 7;
SELECT sum(ST_Intersects('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)))) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT sum(ST_Crosses(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT sum(ST_Within(format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324)) SETTINGS max_block_size = 20;
SELECT sum(ST_Contains('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT sum(ST_Overlaps(format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)), 'POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT sum(ST_Touches('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324)) SETTINGS max_block_size = 1;
SELECT sum(ST_Relate('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', format('LINESTRING({0} {1},{2} {3})', toString(x), toString(y), toString(x + 2), toString(y + 1)), 'T*****FF*')) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));
SELECT uniqExact(ST_Relate('POLYGON((0 0,16 0,16 1,15 1,15 2,14 2,14 3,13 3,13 4,12 4,12 5,11 5,11 6,10 6,10 7,9 7,9 8,8 8,8 9,7 9,7 10,6 10,6 11,5 11,5 12,4 12,4 13,3 13,3 14,2 14,2 15,1 15,1 16,0 16,0 0))', format('POLYGON(({0} {1},{2} {1},{2} {3},{0} {3},{0} {1}))', toString(x), toString(y), toString(x + 2), toString(y + 2)))) FROM (SELECT number % 18 AS x, intDiv(number, 18) AS y FROM numbers(324));

-- The queries of ClickHouse only: the names, the data types, arguments that are not constants, NULLs, errors.
SELECT name, alias_to FROM system.functions WHERE name IN ('ST_Relate', 'ST_RelateMatch', 'ST_Intersects', 'ST_Disjoint', 'ST_Contains', 'ST_Within', 'ST_Covers', 'ST_CoveredBy', 'ST_Touches', 'ST_Crosses', 'ST_Overlaps', 'ST_Equals', 'ST_ContainsProperly', 'ST_IsSimple', 'ST_IsRing') ORDER BY name;
-- The type of the result: not Nullable if all geometries have their own data types.
SELECT toTypeName(intersectsCartesian('POINT(1 1)', 'POINT(1 1)')), toTypeName(intersectsCartesian(readWKT('POINT(1 1)'), CAST((1, 1) AS Point))), toTypeName(intersectsCartesian(CAST((1, 1) AS Point), 'POINT(1 1)')), toTypeName(intersectsCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point)));
SELECT toTypeName(disjointCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(containsCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(withinCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(coversCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(coveredByCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(touchesCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(crossesCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(overlapsCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(equalsCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(containsProperlyCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point)));
SELECT toTypeName(relateCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point))), toTypeName(relateCartesian('POINT(1 1)', CAST((1, 1) AS Point))), toTypeName(relateCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point), '0********')), toTypeName(relateCartesian(CAST((1, 1) AS Point), 'POINT(1 1)', '0********')), toTypeName(relateCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point), toNullable('0********'))), toTypeName(relateCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point), 2)), toTypeName(relateCartesian(readWKT('POINT(1 1)'), CAST((1, 1) AS Point), 2)), toTypeName(relateCartesian(CAST((1, 1) AS Point), CAST((1, 1) AS Point), toNullable(2)));
SELECT toTypeName(relateMatch('0FFFFFFF2', '0********')), toTypeName(relateMatch(toNullable('0FFFFFFF2'), '0********')), toTypeName(geometryIsSimple(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(geometryIsSimple('LINESTRING(0 0,1 1)')), toTypeName(geometryIsRing(CAST([(0, 0), (1, 1)] AS LineString))), toTypeName(geometryIsRing(readWKT('LINESTRING(0 0,1 1)')));
-- The geometry data types.
SELECT relateCartesian(readWKTPoint('POINT(2 2)'), readWKTMultiPolygon('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))')), relateCartesian(readWKTMultiPoint('MULTIPOINT((2 2),(4 4),(9 9))'), readWKTLineString('LINESTRING(0 0,4 4)'));
SELECT relateCartesian(readWKTLineString('LINESTRING(0 0,4 4)'), readWKTMultiLineString('MULTILINESTRING((0 4,4 0),(4 4,8 4))')), relateCartesian(readWKTMultiLineString('MULTILINESTRING((0 4,4 0),(4 4,8 4))'), readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'));
SELECT relateCartesian(readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'), readWKTMultiPolygon('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))')), relateCartesian(readWKTMultiPolygon('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))'), readWKTMultiPoint('MULTIPOINT((2 2),(4 4),(9 9))'));
SELECT relateCartesian(CAST((2, 2) AS Point), CAST([[(1, 1), (5, 1), (5, 5), (1, 5), (1, 1)]] AS Polygon)), relateCartesian(CAST([(2, 2), (4, 4), (9, 9)] AS MultiPoint), CAST([[(0, 4), (4, 0)], [(4, 4), (8, 4)]] AS MultiLineString));
SELECT relateCartesian(CAST([(0, 0), (4, 4)] AS LineString), CAST([[[(0, 0), (3, 0), (3, 3), (0, 3), (0, 0)]], [[(4, 4), (6, 4), (6, 6), (4, 6), (4, 4)]]] AS MultiPolygon)), relateCartesian(readWKT('MULTILINESTRING((0 4,4 0),(4 4,8 4))'), readWKT('LINESTRING(0 0,4 4)'));
SELECT relateCartesian(readWKT('POLYGON((1 1,5 1,5 5,1 5,1 1))'), 'POINT(2 2)'), relateCartesian('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))', readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'));
SELECT intersectsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), disjointCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), containsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), withinCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), coversCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), coveredByCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), touchesCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), crossesCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), overlapsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), equalsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))')), containsProperlyCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPolygon('POLYGON((2 2,6 2,6 6,2 6,2 2))'));
SELECT intersectsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), disjointCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), containsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), withinCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), coversCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), coveredByCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), touchesCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), crossesCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), overlapsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), equalsCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon)), containsProperlyCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), CAST([[(1, 1), (3, 1), (3, 3), (1, 3), (1, 1)]] AS Polygon));
SELECT intersectsCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), disjointCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), containsCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), withinCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), coversCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), coveredByCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), touchesCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), crossesCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), overlapsCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), equalsCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)')), containsProperlyCartesian(CAST([(0, 0), (4, 4)] AS LineString), readWKT('LINESTRING(0 4,4 0)'));
SELECT relateCartesian(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))'), readWKTPoint('POINT(2 2)'), 'T*****FF*'), relateCartesian(CAST([[(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)]] AS Polygon), readWKT('POINT(4 2)'), 'T*****FF*'), relateCartesian(readWKTLineString('LINESTRING(0 0,2 0,2 2,0 0)'), CAST((0, 0) AS Point), 1), relateCartesian(readWKTLineString('LINESTRING(0 0,2 0,2 2,0 0)'), CAST((0, 0) AS Point), 2);
-- A `Ring` is a polygon without holes; a ring that is not closed is closed, and its direction does not matter.
SELECT relateCartesian(CAST([(1, 1), (5, 1), (5, 5), (1, 5), (1, 1)] AS Ring), CAST((2, 2) AS Point)), relateCartesian(CAST([(1, 1), (5, 1), (5, 5), (1, 5)] AS Ring), CAST((2, 2) AS Point)), relateCartesian(CAST([(1, 5), (5, 5), (5, 1), (1, 1), (1, 5)] AS Ring), CAST((2, 2) AS Point)), relateCartesian(CAST([[(1, 1), (5, 1), (5, 5), (1, 5)]] AS Polygon), CAST((2, 2) AS Point));
SELECT containsCartesian(CAST([(1, 1), (5, 1), (5, 5), (1, 5), (1, 1)] AS Ring), CAST((3, 3) AS Point)), withinCartesian(CAST([(2, 2), (4, 4)] AS LineString), CAST([(1, 1), (5, 1), (5, 5), (1, 5)] AS Ring)), equalsCartesian(CAST([(1, 5), (5, 5), (5, 1), (1, 1)] AS Ring), readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))')), touchesCartesian(CAST([(1, 1), (5, 1), (5, 5), (1, 5), (1, 1)] AS Ring), CAST([(5, 1), (9, 1), (9, 5), (5, 5), (5, 1)] AS Ring)), overlapsCartesian(CAST([(1, 1), (5, 1), (5, 5), (1, 5), (1, 1)] AS Ring), readWKTMultiPolygon('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))'));
SELECT geometryIsSimple(CAST((1, 2) AS Point)), geometryIsSimple(readWKTMultiPoint('MULTIPOINT((1 1),(2 2),(1 1))')), geometryIsSimple(CAST([(0, 0), (4, 4), (4, 0), (0, 4)] AS LineString)), geometryIsSimple(readWKTMultiLineString('MULTILINESTRING((0 0,2 2),(2 2,4 0))')), geometryIsSimple(CAST([(1, 1), (5, 1), (5, 5), (1, 5)] AS Ring)), geometryIsSimple(CAST([(0, 0), (4, 4), (4, 0), (0, 4), (0, 0)] AS Ring)), geometryIsSimple(readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))')), geometryIsSimple(readWKTMultiPolygon('MULTIPOLYGON(((0 0,3 0,3 3,0 3,0 0)),((4 4,6 4,6 6,4 6,4 4)))')), geometryIsSimple(readWKT('LINESTRING(0 0,4 4,4 0,0 4)'));
SELECT geometryIsRing(CAST([(0, 0), (4, 0), (4, 4), (0, 0)] AS LineString)), geometryIsRing(readWKTLineString('LINESTRING(0 0,4 0,4 4)')), geometryIsRing(readWKT('LINESTRING(0 0,4 4,4 0,0 4,0 0)')), geometryIsRing('LINESTRING(0 0,4 0,4 4,0 4,0 0)');
-- A point with NaN is the empty point.
SELECT relateCartesian(CAST((nan, nan) AS Point), readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))')), intersectsCartesian(CAST((nan, nan) AS Point), readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))')), disjointCartesian(readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'), CAST((nan, nan) AS Point)), equalsCartesian(CAST((nan, nan) AS Point), 'POINT EMPTY'), geometryIsSimple(CAST((nan, nan) AS Point));
-- Arguments that are not constants.
SELECT containsCartesian(materialize('POLYGON((0 0,4 0,4 4,0 4,0 0))'), materialize('POINT(2 2)')), relateCartesian(materialize('POLYGON((0 0,4 0,4 4,0 4,0 0))'), materialize(CAST((2, 2) AS Point))), relateCartesian(materialize(readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))')), materialize('POINT(2 2)'), materialize('T*****FF*')), relateCartesian(materialize('LINESTRING(0 0,2 0,2 2,0 0)'), materialize('POINT(0 0)'), materialize(2)), relateMatch(materialize('212101212'), materialize('T*T***T**')), geometryIsSimple(materialize('LINESTRING(0 0,4 4,4 0,0 4)')), geometryIsRing(materialize(CAST([(0, 0), (4, 0), (4, 4), (0, 0)] AS LineString)));
SELECT intersectsCartesian(toLowCardinality('POINT(2 2)'), 'POLYGON((0 0,4 0,4 4,0 4,0 0))'), withinCartesian(toNullable('POINT(2 2)'), toLowCardinality('POLYGON((0 0,4 0,4 4,0 4,0 0))')), relateCartesian(toLowCardinality('POINT(2 2)'), toNullable('POLYGON((0 0,4 0,4 4,0 4,0 0))')), relateMatch(toLowCardinality('212101212'), toNullable('T*T***T**'));
SELECT intersectsCartesian(CAST(NULL AS Nullable(String)), 'POINT(1 1)'), containsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', CAST(NULL AS Nullable(String))), relateCartesian('POINT(1 1)', CAST(NULL AS Nullable(String))), relateCartesian('POINT(1 1)', 'POINT(1 1)', CAST(NULL AS Nullable(String))), relateCartesian('POINT(1 1)', 'POINT(1 1)', CAST(NULL AS Nullable(Int64))), relateMatch(CAST(NULL AS Nullable(String)), 'T********'), relateMatch('0FFFFFFF2', CAST(NULL AS Nullable(String))), geometryIsSimple(CAST(NULL AS Nullable(String))), geometryIsRing(CAST(NULL AS Nullable(String)));
-- A column with NULLs and a constant, in both orders.
SELECT containsCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', g), coversCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', g), relateCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', g), relateCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', g, 'T*****FF*') FROM (SELECT arrayJoin(['POINT(2 2)', 'LINESTRING(0 0,4 4)', NULL, 'POLYGON((1 1,3 1,3 3,1 3,1 1))', 'POLYGON EMPTY', 'POINT(4 2)']) AS g);
SELECT withinCartesian(g, 'POLYGON((0 0,4 0,4 4,0 4,0 0))'), touchesCartesian(g, readWKTPolygon('POLYGON((0 0,4 0,4 4,0 4,0 0))')), relateCartesian(g, 'POLYGON((0 0,4 0,4 4,0 4,0 0))'), relateCartesian(g, 'POLYGON((0 0,4 0,4 4,0 4,0 0))', 2), geometryIsSimple(g) FROM (SELECT arrayJoin(['POINT(2 2)', 'LINESTRING(0 0,4 4)', NULL, 'POLYGON((1 1,3 1,3 3,1 3,1 1))', 'POLYGON EMPTY', 'POINT(4 2)']) AS g);
-- Both geometries are constants and the third argument is a column.
SELECT relateCartesian('POLYGON((0 0,4 0,4 4,0 4,0 0))', 'POINT(2 2)', arrayJoin(['T*****FF*', 'F********', '0FFFFF212', '0F*FF*21*']));
SELECT relateCartesian('LINESTRING(0 0,2 0,2 2,0 0)', 'POINT(0 0)', number + 1) FROM numbers(4);
SELECT relateMatch(arrayJoin(['212101212', 'FF2FF1212', '0FFFFF212', '2FFF1FFF2']), 'T*F**F***');
-- A constant polygon and a column of the `Point` or `LineString` data type.
SELECT count(), sum(containsCartesian('POLYGON((1 1,5 1,5 5,1 5,1 1))', CAST((number % 7, intDiv(number, 7)) AS Point))), sum(containsCartesian(readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'), CAST((number % 7, intDiv(number, 7)) AS Point))), sum(withinCartesian(CAST((number % 7, intDiv(number, 7)) AS Point), readWKT('POLYGON((1 1,5 1,5 5,1 5,1 1))'))), sum(intersectsCartesian(readWKTPolygon('POLYGON((1 1,5 1,5 5,1 5,1 1))'), CAST([(number % 7, intDiv(number, 7)), (number % 7 + 2, intDiv(number, 7) + 1)] AS LineString))) FROM numbers(49);
-- A constant area and the 300 * 300 points of a lattice of halves around it, many of them exactly on its rings.
-- A thread prepares the area once and locates more points in it than the grid of a prepared area waits for
-- (the queries run in one thread, so that it gets all the points), so the grid is built in the middle of a query:
-- the first points are located without it, the rest by the cells of the grid, and exactly in the cells
-- that the rings pass. PostGIS returns the same counts.
-- A polygon with a notch: 201 * 201 - 39 * 120 = 35721 points are in it, 1040 of them on its ring.
WITH 'POLYGON((0 0,100 0,100 100,60 100,60 40,40 40,40 100,0 100,0 0))' AS c, CAST((number % 300 / 2 - 20, intDiv(number, 300) / 2 - 20) AS Point) AS p SELECT count(), sum(containsCartesian(c, p)), sum(intersectsCartesian(c, p)), sum(touchesCartesian(p, c)), sum(withinCartesian(p, c)), sum(coveredByCartesian(p, c)), sum(disjointCartesian(c, p)), sum(relateCartesian(c, p) = '0F2FF1FF2'), sum(relateCartesian(p, c) = 'F0FFFF212'), sum(relateCartesian(c, p, 'FF*FF****')) FROM numbers(90000) SETTINGS max_threads = 1;
-- Four polygons: one with a hole, one in that hole, one that touches the first one in a point, and a comb
-- of 33 points; the points and pairs of them as a `MultiPoint`.
WITH 'MULTIPOLYGON(((0 0,60 0,60 60,0 60,0 0),(20 20,40 20,40 40,20 40,20 20)),((25 25,35 25,35 35,25 35,25 25)),((60 60,100 60,100 100,60 100,60 60)),((70 0,100 0,100 40,98 40,98 10,96 10,96 40,94 40,94 10,92 10,92 40,90 40,90 10,88 10,88 40,86 40,86 10,84 10,84 40,82 40,82 10,80 10,80 40,78 40,78 10,76 10,76 40,74 40,74 10,72 10,72 40,70 40,70 0)))' AS c, number % 300 / 2 - 20 AS x, intDiv(number, 300) / 2 - 20 AS y, CAST((x, y) AS Point) AS p, CAST([(x, y), (x + 0.5, y)] AS MultiPoint) AS m SELECT count(), sum(withinCartesian(p, c)), sum(touchesCartesian(p, c)), sum(disjointCartesian(p, c)), sum(coversCartesian(c, m)), sum(withinCartesian(m, c)), sum(touchesCartesian(m, c)), sum(relateCartesian(m, c) = '00FFFF212'), sum(relateCartesian(c, m, 'T*****FF*')) FROM numbers(90000) SETTINGS max_threads = 1;
-- Ten slanted strips whose bounding boxes overlap: the polygons that can have a point are found by their boxes.
WITH 'MULTIPOLYGON(((0 0,5 0,45 40,40 40,0 0)),((10 0,15 0,55 40,50 40,10 0)),((20 0,25 0,65 40,60 40,20 0)),((30 0,35 0,75 40,70 40,30 0)),((40 0,45 0,85 40,80 40,40 0)),((50 0,55 0,95 40,90 40,50 0)),((60 0,65 0,105 40,100 40,60 0)),((70 0,75 0,115 40,110 40,70 0)),((80 0,85 0,125 40,120 40,80 0)),((90 0,95 0,135 40,130 40,90 0)))' AS c, CAST((number % 300 / 2 - 20, intDiv(number, 300) / 2 - 20) AS Point) AS p SELECT count(), sum(withinCartesian(p, c)), sum(touchesCartesian(c, p)), sum(intersectsCartesian(p, c)), sum(relateCartesian(c, p) = '0F2FF1FF2'), sum(relateCartesian(p, c, 'F0FFFF***')) FROM numbers(90000) SETTINGS max_threads = 1;
-- A polygon of 104 points with a zigzag side: the cells that its ring passes are answered by the index of its segments.
WITH CAST([arrayConcat([(0., 0.), (100., 0.)], arrayMap(i -> (100. - i, 50. + i % 2 * 10), range(101)), [(0., 0.)])] AS Polygon) AS c, CAST((number % 300 / 2 - 20, intDiv(number, 300) / 2 - 20) AS Point) AS p SELECT length(c[1]), count(), sum(containsCartesian(c, p)), sum(touchesCartesian(c, p)), sum(coveredByCartesian(p, c)), sum(relateCartesian(p, c, 'F0FFFF***')) FROM numbers(90000) SETTINGS max_threads = 1;
-- A line of no length: the predicates follow the matrix. PostGIS returns the same matrices, and says that
-- the geometries of the first pair are disjoint and the ones of the second pair do not intersect but touch.
SELECT relateCartesian('LINESTRING(1 1,1 1)', 'LINESTRING(0 0,4 4)'), intersectsCartesian('LINESTRING(1 1,1 1)', 'LINESTRING(0 0,4 4)'), disjointCartesian('LINESTRING(1 1,1 1)', 'LINESTRING(0 0,4 4)'), withinCartesian('LINESTRING(1 1,1 1)', 'LINESTRING(0 0,4 4)');
SELECT relateCartesian('LINESTRING(0 0,0 0)', 'LINESTRING(0 0,4 4)'), intersectsCartesian('LINESTRING(0 0,0 0)', 'LINESTRING(0 0,4 4)'), touchesCartesian('LINESTRING(0 0,0 0)', 'LINESTRING(0 0,4 4)'), relateCartesian('LINESTRING(1 1,1 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))'), withinCartesian('LINESTRING(1 1,1 1)', 'POLYGON((0 0,4 0,4 4,0 4,0 0))');
-- Errors.
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 'T*'); -- { serverError BAD_ARGUMENTS }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 'T*******X'); -- { serverError BAD_ARGUMENTS }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 0); -- { serverError BAD_ARGUMENTS }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 5); -- { serverError BAD_ARGUMENTS }
SELECT relateCartesian('POINT(1 1)', materialize('POINT(1 1)'), -1); -- { serverError BAD_ARGUMENTS }
SELECT relateMatch('0FFFFFFF2', 'T*'); -- { serverError BAD_ARGUMENTS }
SELECT relateMatch('0FFFFFFFX', 'T********'); -- { serverError BAD_ARGUMENTS }
SELECT geometryIsRing('POLYGON((0 0,4 0,4 4,0 0))'); -- { serverError BAD_ARGUMENTS }
SELECT geometryIsRing(CAST((1, 1) AS Point)); -- { serverError BAD_ARGUMENTS }
SELECT geometryIsRing(materialize('MULTILINESTRING((0 0,4 0,4 4,0 0))')); -- { serverError BAD_ARGUMENTS }
SELECT intersectsCartesian(CAST((inf, 1) AS Point), 'POINT(1 1)'); -- { serverError BAD_ARGUMENTS }
SELECT containsCartesian('POLYGON((0 0,4 0,4 4,0 0))', 'LINESTRING(0 0,nan 1)'); -- { serverError BAD_ARGUMENTS }
SELECT relateCartesian('POINT(1 1)', 'GEOMETRYCOLLECTION(POINT(1 1))'); -- { serverError BAD_ARGUMENTS }
SELECT intersectsCartesian('POINT(1 1)', 'not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryIsSimple('not a geometry'); -- { serverError CANNOT_PARSE_TEXT }
SELECT intersectsCartesian('POINT(1 1)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT intersectsCartesian('POINT(1 1)', 'POINT(1 1)', 'POINT(1 1)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT relateCartesian('POINT(1 1)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 'T********', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT relateMatch('0FFFFFFF2'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryIsSimple(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryIsRing('LINESTRING(0 0,1 1)', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT intersectsCartesian('POINT(1 1)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT relateCartesian('POINT(1 1)', 'POINT(1 1)', [1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT relateMatch('0FFFFFFF2', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT relateMatch(CAST((1, 1) AS Point), 'T********'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryIsSimple(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
