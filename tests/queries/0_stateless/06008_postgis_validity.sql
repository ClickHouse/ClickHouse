-- The validity of geometries as the OGC standard defines it: whether a geometry is valid, the reason if it is not,
-- and the detail with the place of the error.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7.

-- Valid geometries of every type, and empty ones.
SELECT ST_IsValid('POINT(1 2)');
SELECT ST_IsValidReason('POINT(1 2)');
SELECT ST_IsValid('MULTIPOINT((1 1),(1 1),(2 2))');
SELECT ST_IsValidReason('MULTIPOINT((1 1),(1 1),(2 2))');
SELECT ST_IsValid('LINESTRING(0 0,1 1)');
SELECT ST_IsValidReason('LINESTRING(0 0,1 1)');
SELECT ST_IsValid('LINESTRING(0 0,1 1,0 1,1 0)');
SELECT ST_IsValidReason('LINESTRING(0 0,1 1,0 1,1 0)');
SELECT ST_IsValid('LINESTRING(0 0,1 0,1 1,0 0)');
SELECT ST_IsValidReason('LINESTRING(0 0,1 0,1 1,0 0)');
SELECT ST_IsValid('LINESTRING(0 0,0 0,1 1,1 1)');
SELECT ST_IsValidReason('LINESTRING(0 0,0 0,1 1,1 1)');
SELECT ST_IsValid('MULTILINESTRING((0 0,1 1),(1 1,2 2),(0 1,1 0))');
SELECT ST_IsValidReason('MULTILINESTRING((0 0,1 1),(1 1,2 2),(0 1,1 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((5 5,6 5,6 6,5 6,5 5)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((5 5,6 5,6 6,5 6,5 5)))');
SELECT ST_IsValid('POINT EMPTY');
SELECT ST_IsValidReason('POINT EMPTY');
SELECT ST_IsValid('MULTIPOINT EMPTY');
SELECT ST_IsValidReason('MULTIPOINT EMPTY');
SELECT ST_IsValid('LINESTRING EMPTY');
SELECT ST_IsValidReason('LINESTRING EMPTY');
SELECT ST_IsValid('MULTILINESTRING EMPTY');
SELECT ST_IsValidReason('MULTILINESTRING EMPTY');
SELECT ST_IsValid('POLYGON EMPTY');
SELECT ST_IsValidReason('POLYGON EMPTY');
SELECT ST_IsValid('MULTIPOLYGON EMPTY');
SELECT ST_IsValidReason('MULTIPOLYGON EMPTY');

-- Valid polygons that look wrong: repeated points, rings that touch in points, a polygon in a hole of another one, huge and tiny coordinates, many monotone pieces.
SELECT ST_IsValid('POLYGON((0 0,0 0,10 0,10 10,10 10,0 10,0 0,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,0 0,10 0,10 10,10 10,0 10,0 0,0 0))');
SELECT ST_IsValid('POLYGON((0 0,5 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,5 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,5 2,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,5 2,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,4 2,2 4,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,4 2,2 4,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,6 3,4 3,5 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,6 3,4 3,5 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,3 3,4 2,5 5),(5 5,7 3,8 5,5 5),(5 5,6 8,4 8,5 5))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,3 3,4 2,5 5),(5 5,7 3,8 5,5 5),(5 5,6 8,4 8,5 5))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,2 4,2 6,0 5),(2 4,4 4,4 3,2 4),(4 4,6 4,6 6,4 4))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,2 4,2 6,0 5),(2 4,4 4,4 3,2 4),(4 4,6 4,6 6,4 4))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((1 1,2 1,2 2,1 2,1 1)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((1 1,2 1,2 2,1 2,1 1)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((4 2,6 1,6 3,4 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((4 2,6 1,6 3,4 2)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))');
SELECT ST_IsValid('MULTIPOLYGON(((4 4,6 4,6 6,4 6,4 4)),((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((4 4,6 4,6 6,4 6,4 4)),((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((2 2,6 4,4 6,2 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((2 2,6 4,4 6,2 2)))');
SELECT ST_IsValid('POLYGON((1e308 1e308,-1e308 1e308,-1e308 -1e308,1e308 -1e308,1e308 1e308))');
SELECT ST_IsValidReason('POLYGON((1e308 1e308,-1e308 1e308,-1e308 -1e308,1e308 -1e308,1e308 1e308))');
SELECT ST_IsValid('POLYGON((0 0,1e-300 0,1e-300 1e-300,0 1e-300,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1e-300 0,1e-300 1e-300,0 1e-300,0 0))');
SELECT ST_IsValid('POLYGON((0 0,1 3,2 0,3 3,4 0,5 3,6 0,7 3,8 0,9 3,10 0,11 3,12 0,13 3,14 0,15 3,16 0,16 -2,0 -2,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1 3,2 0,3 3,4 0,5 3,6 0,7 3,8 0,9 3,10 0,11 3,12 0,13 3,14 0,15 3,16 0,16 -2,0 -2,0 0))');

-- Every kind of error. The reason has the place of the error.
SELECT ST_IsValid('LINESTRING(0 0,0 0)');
SELECT ST_IsValidReason('LINESTRING(0 0,0 0)');
SELECT ST_IsValid('LINESTRING(3 4,3 4,3 4)');
SELECT ST_IsValidReason('LINESTRING(3 4,3 4,3 4)');
SELECT ST_IsValid('MULTILINESTRING((0 0,1 1),(2 2,2 2))');
SELECT ST_IsValidReason('MULTILINESTRING((0 0,1 1),(2 2,2 2))');
SELECT ST_IsValid('POLYGON((0 0,1 0,1 0,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1 0,1 0,0 0))');
SELECT ST_IsValid('POLYGON((1 1,1 1,1 1,1 1))');
SELECT ST_IsValidReason('POLYGON((1 1,1 1,1 1,1 1))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 2,2 2,1 1))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,2 2,2 2,1 1))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,5 5,6 6,5 5)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,5 5,6 6,5 5)))');
SELECT ST_IsValid('LINESTRING(0 0,nan 1)');
SELECT ST_IsValidReason('LINESTRING(0 0,nan 1)');
SELECT ST_IsValid('MULTIPOINT((0 0),(nan 1))');
SELECT ST_IsValidReason('MULTIPOINT((0 0),(nan 1))');
SELECT ST_IsValid('POLYGON((0 0,1 0,nan 1,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1 0,nan 1,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,3 1,3 0,0 0.7,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,3 1,3 0,0 0.7,0 0))');
SELECT ST_IsValid('POLYGON((0 0,2 0,2 2,1 2,1 3,1 2,0 2,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,2 0,2 2,1 2,1 3,1 2,0 2,0 0))');
SELECT ST_IsValid('POLYGON((0 0,1 1,2 2,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1 1,2 2,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 6,5 6,5 5))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 6,5 6,5 5))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 2,2 2,2 4,0 4,0 2))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 2,2 2,2 4,0 4,0 2))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,5 1,5 5,1 5,1 1),(3 3,7 3,7 7,3 7,3 3))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,5 1,5 5,1 5,1 1),(3 3,7 3,7 7,3 7,3 3))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((4 0,8 0,8 4,4 4,4 0)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((4 0,8 0,8 4,4 4,4 0)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((0 0,4 0,4 4,0 4,0 0)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((0 0,4 0,4 4,0 4,0 0)))');
SELECT ST_IsValid('POLYGON((1e308 1e308,-1e308 1e308,1e308 -1e308,-1e308 -1e308,1e308 1e308))');
SELECT ST_IsValidReason('POLYGON((1e308 1e308,-1e308 1e308,1e308 -1e308,-1e308 -1e308,1e308 1e308))');
SELECT ST_IsValid('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,5 0,0 10,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,5 0,0 10,0 0))');
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))');
SELECT ST_IsValid('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))');
SELECT ST_IsValidReason('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))');
SELECT ST_IsValid('POLYGON((0 0,2 0,2 2,1 2,1 1,1 2,0 2,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,2 0,2 2,1 2,1 1,1 2,0 2,0 0))');
SELECT ST_IsValid('POLYGON((0 0,1 3,2 0,3 3,4 0,5 3,6 0,7 3,8 -2,9 3,10 0,11 3,12 0,13 3,14 0,15 3,16 0,16 -2,0 -2,0 0))');
SELECT ST_IsValidReason('POLYGON((0 0,1 3,2 0,3 3,4 0,5 3,6 0,7 3,8 -2,9 3,10 0,11 3,12 0,13 3,14 0,15 3,16 0,16 -2,0 -2,0 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(10 5,12 4,12 6,10 5))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(10 5,12 4,12 6,10 5))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(-5 -5,15 -5,15 15,-5 15,-5 -5))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(-5 -5,15 -5,15 15,-5 15,-5 -5))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,5 3,5 5,3 5,3 3),(1 1,9 1,9 9,1 9,1 1))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,5 3,5 5,3 5,3 3),(1 1,9 1,9 9,1 9,1 1))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(1 1,5 3,3 5,1 1))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(1 1,5 3,3 5,1 1))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))');
SELECT ST_IsValid('MULTIPOLYGON(((2 2,4 2,4 4,2 4,2 2)),((0 0,10 0,10 10,0 10,0 0)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((2 2,4 2,4 4,2 4,2 2)),((0 0,10 0,10 10,0 10,0 0)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,4 2,2 4,0 0)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,4 2,2 4,0 0)))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(6 6,8 6,8 8,6 8,6 6)),((2 2,4 2,4 4,2 4,2 2)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(6 6,8 6,8 8,6 8,6 6)),((2 2,4 2,4 4,2 4,2 2)))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,6 5,5 10,4 5,5 0))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,6 5,5 10,4 5,5 0))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,2 4,3 2,5 5),(5 5,8 4,7 2,5 5),(3 2,7 2,5 1,3 2))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,2 4,3 2,5 5),(5 5,8 4,7 2,5 5),(3 2,7 2,5 1,3 2))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 4,4 2,4 4,2 4),(4 2,6 2,6 4,4 2),(6 4,8 6,6 6,6 4),(6 6,4 8,2 4,6 6))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 4,4 2,4 4,2 4),(4 2,6 2,6 4,4 2),(6 4,8 6,6 6,6 4),(6 6,4 8,2 4,6 6))');

-- Several errors: the one that is found first is reported.
SELECT ST_IsValid('MULTIPOLYGON(((0 0,2 2,2 0,0 2,0 0)),((5 5,6 6,6 6,5 5)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,2 2,2 0,0 2,0 0)),((5 5,6 6,6 6,5 5)))');
SELECT ST_IsValid('POLYGON((0 0,10 10,10 0,0 10,0 0),(20 20,21 20,21 21,20 20))');
SELECT ST_IsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0),(20 20,21 20,21 21,20 20))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3),(20 20,21 20,21 21,20 20))');
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3),(20 20,21 20,21 21,20 20))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5)),((6 6,8 6,8 8,6 8,6 6)))');
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5)),((6 6,8 6,8 8,6 8,6 6)))');

-- The detail: the verdict, the reason without the place, and the place. The reason with the flags has no place either.
SELECT (ST_IsValidDetail('LINESTRING(0 0,0 0)')).valid::int;
SELECT (ST_IsValidDetail('LINESTRING(0 0,0 0)')).reason;
SELECT ST_AsText((ST_IsValidDetail('LINESTRING(0 0,0 0)')).location);
SELECT ST_IsValidReason('LINESTRING(0 0,0 0)', 0);
SELECT (ST_IsValidDetail('LINESTRING(0 0,nan 1)')).valid::int;
SELECT (ST_IsValidDetail('LINESTRING(0 0,nan 1)')).reason;
SELECT ST_IsValidReason('LINESTRING(0 0,nan 1)', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))')).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))')).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))')).location);
SELECT ST_IsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))')).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))')).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))')).location);
SELECT ST_IsValidReason('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))')).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))')).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))')).location);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))')).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))')).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))')).location);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))', 0);
SELECT (ST_IsValidDetail('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))')).valid::int;
SELECT (ST_IsValidDetail('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))')).reason;
SELECT ST_AsText((ST_IsValidDetail('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))')).location);
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))')).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))')).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))')).location);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))')).valid::int;
SELECT (ST_IsValidDetail('POINT EMPTY')).valid::int;

-- The flag 1: a ring may touch itself if the part that it cuts off is outside of the polygon.
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))', 1);
SELECT ST_IsValid('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,5 0,0 10,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,5 0,0 10,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 -3,3 -3,5 0,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 -3,3 -3,5 0,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,5 15,15 15,15 5,10 5,12 8,8 8,10 5,5 5))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,5 15,15 15,15 5,10 5,12 8,8 8,10 5,5 5))', 1);
SELECT ST_IsValid('POLYGON((4 0,4 3,2 3,1 0,3 3,4 0))', 1);
SELECT ST_IsValidReason('POLYGON((4 0,4 3,2 3,1 0,3 3,4 0))', 1);
SELECT ST_IsValid('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 1);
SELECT ST_IsValidReason('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,2 0,2 2,1 2,1 1,1 2,0 2,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,2 0,2 2,1 2,1 1,1 2,0 2,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,8 6,2 6,5 0,0 0),(4 4,6 4,5 5,4 4))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,8 6,2 6,5 0,0 0),(4 4,6 4,5 5,4 4))', 1);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0,5 5,3 7,7 7,5 5,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0,5 5,3 7,7 7,5 5,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))', 1);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 1);
SELECT ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 1);
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 1);
SELECT ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 1);
SELECT ST_IsValid('LINESTRING(0 0,0 0)', 1);
SELECT ST_IsValidReason('LINESTRING(0 0,0 0)', 1);
SELECT ST_IsValid('POINT(1 2)', 1);
SELECT ST_IsValidReason('POINT(1 2)', 1);
SELECT ST_IsValid('POLYGON EMPTY', 1);
SELECT ST_IsValidReason('POLYGON EMPTY', 1);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))', 0);
SELECT ST_IsValid('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,5 0,0 10,0 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 -3,3 -3,5 0,0 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,5 15,15 15,15 5,10 5,12 8,8 8,10 5,5 5))', 0);
SELECT ST_IsValid('POLYGON((4 0,4 3,2 3,1 0,3 3,4 0))', 0);
SELECT ST_IsValid('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,2 0,2 2,1 2,1 1,1 2,0 2,0 0))', 0);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,8 6,2 6,5 0,0 0),(4 4,6 4,5 5,4 4))', 0);
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0,5 5,3 7,7 7,5 5,0 0))', 0);
SELECT (ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1)).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 0)).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 0)).location);
SELECT (ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 1)).valid::int;
SELECT (ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 0)).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 0)).location);
SELECT (ST_IsValidDetail('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 1)).valid::int;
SELECT (ST_IsValidDetail('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 0)).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 0)).location);
SELECT (ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 1)).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((0 0,2 0,1 1,2 2,0 2,1 1,0 0))', 1)).location);
SELECT (ST_IsValidDetail('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 1)).reason;
SELECT ST_AsText((ST_IsValidDetail('POLYGON((4 0,3 3,1 0,2 3,4 3,4 0))', 1)).location);

-- Only the lowest bit of the flags has a meaning.
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 2);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 3);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 4);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 5);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', -1);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', -2);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 256);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 257);
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 2);
SELECT ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 3);

-- NULL arguments.
SELECT ST_IsValid(CAST(NULL AS Nullable(String)));
SELECT ST_IsValid(CAST(NULL AS Nullable(String)), 1);
SELECT ST_IsValidReason(CAST(NULL AS Nullable(String)));
SELECT ST_IsValidReason(CAST(NULL AS Nullable(String)), 1);
SELECT (ST_IsValidDetail(CAST(NULL AS Nullable(String)))).valid;
SELECT ST_AsText((ST_IsValidDetail(CAST(NULL AS Nullable(String)))).location);
SELECT (ST_IsValidDetail(CAST(NULL AS Nullable(String)), 1)).reason;
SELECT ST_IsValid('POINT(1 2)', NULL);
SELECT ST_IsValidReason('POINT(1 2)', NULL);

-- The queries of ClickHouse only: the data types, values of the geometry data types, rings that are not closed,
-- NaN and infinite coordinates, arguments that are not constants, errors.

-- The data types of the results. A result can be NULL if an argument is a String, a Geometry or Nullable.
SELECT toTypeName(ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))')), toTypeName(ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1)), toTypeName(ST_IsValid(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'))), toTypeName(ST_IsValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring))), toTypeName(ST_IsValid(CAST((1, 2) AS Point), 1)), toTypeName(ST_IsValid(CAST((1, 2) AS Point), CAST(1 AS Nullable(Int8))));
SELECT toTypeName(ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0))')), toTypeName(ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1)), toTypeName(ST_IsValidReason(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'))), toTypeName(ST_IsValidReason(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring))), toTypeName(ST_IsValidReason(CAST((1, 2) AS Point), 1)), toTypeName(ST_IsValidReason(CAST((1, 2) AS Point), CAST(1 AS Nullable(Int8))));
SELECT toTypeName(ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))')), toTypeName(ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1)), toTypeName(ST_IsValidDetail(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'))), toTypeName(ST_IsValidDetail(CAST((1, 2) AS Point), CAST(1 AS Nullable(Int8))));
SELECT toTypeName(ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring))), toTypeName(ST_IsValidDetail(CAST((1, 2) AS Point), 1)) SETTINGS print_pretty_type_names = 0;
SELECT toTypeName(tupleElement(ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring)), 'valid')), toTypeName(tupleElement(ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring)), 'reason')), toTypeName(tupleElement(ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring)), 'location')), toTypeName((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))')).valid), toTypeName((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))')).reason), toTypeName((ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))')).location);

-- The names: the functions and their aliases, which are found in any letter case.
SELECT geometryIsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))'), geometryIsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 1), st_isvalid('POLYGON((0 0,10 10,10 0,0 10,0 0))'), ST_ISVALID('POLYGON((0 0,10 10,10 0,0 10,0 0))');
SELECT geometryIsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))'), geometryIsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))', 1), st_isvalidreason('POLYGON((0 0,10 10,10 0,0 10,0 0))'), ST_ISVALIDREASON('POLYGON((0 0,10 10,10 0,0 10,0 0))');
SELECT geometryIsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))'), geometryIsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))', 1), st_isvaliddetail('POLYGON((0 0,10 10,10 0,0 10,0 0))'), ST_ISVALIDDETAIL('POLYGON((0 0,10 10,10 0,0 10,0 0))');

-- The detail as a tuple and its elements. A valid geometry has an empty reason and the empty point as the place.
SELECT ST_IsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS d, d.valid, d.reason, d.location, ST_AsText(d.location);
SELECT ST_IsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0))') AS d, d.valid, d.reason, d.location, ST_AsText(d.location);
SELECT ST_IsValidDetail(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring)) AS d, d.valid, d.reason, d.location, ST_AsText(d.location);
SELECT ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring)) AS d, d.valid, d.reason, d.location, ST_AsText(d.location);
SELECT ST_IsValidDetail('POLYGON((0 0,3 1,3 0,0 1,0 0))'), ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))'), ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1), ST_IsValidDetail('POINT EMPTY');
SELECT ST_IsValidDetail(CAST(NULL AS Nullable(String))), ST_IsValidDetail(NULL), ST_IsValid(NULL), ST_IsValidReason(NULL), ST_IsValidDetail('POINT(1 2)', NULL);

-- Values of every geometry data type and of Geometry.
SELECT ST_IsValid(CAST((1, 2) AS Point)), ST_IsValidReason(CAST((1, 2) AS Point)), ST_IsValidDetail(CAST((1, 2) AS Point));
SELECT ST_IsValid(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint)), ST_IsValidReason(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint)), ST_IsValidDetail(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint));
SELECT ST_IsValid(CAST([(0, 0), (1, 1)] AS LineString)), ST_IsValidReason(CAST([(0, 0), (1, 1)] AS LineString)), ST_IsValidDetail(CAST([(0, 0), (1, 1)] AS LineString));
SELECT ST_IsValid(CAST([(3, 4), (3, 4)] AS LineString)), ST_IsValidReason(CAST([(3, 4), (3, 4)] AS LineString)), ST_IsValidDetail(CAST([(3, 4), (3, 4)] AS LineString));
SELECT ST_IsValid(CAST([(3, 4)] AS LineString)), ST_IsValidReason(CAST([(3, 4)] AS LineString)), ST_IsValidDetail(CAST([(3, 4)] AS LineString));
SELECT ST_IsValid(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString)), ST_IsValidReason(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString)), ST_IsValidDetail(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString));
SELECT ST_IsValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring)), ST_IsValidDetail(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring));
SELECT ST_IsValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring)), ST_IsValidDetail(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]] AS Polygon)), ST_IsValidDetail(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]] AS Polygon)), ST_IsValidDetail(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]] AS Polygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]]] AS MultiPolygon)), ST_IsValidDetail(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]]] AS MultiPolygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]], [[(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]], [[(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]]] AS MultiPolygon)), ST_IsValidDetail(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]], [[(20, 20), (21, 20), (21, 21), (20, 21), (20, 20)]]] AS MultiPolygon));
SELECT ST_IsValid(readWKTPoint('POINT(1 2)')), ST_IsValidReason(readWKTPoint('POINT(1 2)')), ST_IsValidReason(readWKTPoint('POINT(1 2)'), 0), ST_IsValidDetail(readWKTPoint('POINT(1 2)'));
SELECT ST_IsValid(readWKTLineString('LINESTRING(0 0,0 0)')), ST_IsValidReason(readWKTLineString('LINESTRING(0 0,0 0)')), ST_IsValidReason(readWKTLineString('LINESTRING(0 0,0 0)'), 0), ST_IsValidDetail(readWKTLineString('LINESTRING(0 0,0 0)'));
SELECT ST_IsValid(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))')), ST_IsValidReason(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))')), ST_IsValidReason(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))'), 0), ST_IsValidDetail(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))'));
SELECT ST_IsValid(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))')), ST_IsValidReason(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))')), ST_IsValidReason(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))'), 0), ST_IsValidDetail(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))'));
SELECT ST_IsValid(readWKT('POINT(1 2)')), ST_IsValidReason(readWKT('POINT(1 2)')), ST_IsValidReason(readWKT('POINT(1 2)'), 0), ST_IsValidDetail(readWKT('POINT(1 2)'));
SELECT ST_IsValid(readWKT('LINESTRING(0 0,0 0)')), ST_IsValidReason(readWKT('LINESTRING(0 0,0 0)')), ST_IsValidReason(readWKT('LINESTRING(0 0,0 0)'), 0), ST_IsValidDetail(readWKT('LINESTRING(0 0,0 0)'));
SELECT ST_IsValid(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))')), ST_IsValidReason(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))')), ST_IsValidReason(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))'), 0), ST_IsValidDetail(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1),(3 3,5 3,5 5,3 5,3 3))'));
SELECT ST_IsValid(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))')), ST_IsValidReason(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))')), ST_IsValidReason(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))'), 0), ST_IsValidDetail(readWKT('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((2 2,6 2,6 6,2 6,2 2)))'));

-- Empty values of the data types are valid.
SELECT ST_IsValid(CAST([] AS MultiPoint)), ST_IsValidReason(CAST([] AS MultiPoint)), ST_IsValidDetail(CAST([] AS MultiPoint), 1);
SELECT ST_IsValid(CAST([] AS LineString)), ST_IsValidReason(CAST([] AS LineString)), ST_IsValidDetail(CAST([] AS LineString), 1);
SELECT ST_IsValid(CAST([] AS MultiLineString)), ST_IsValidReason(CAST([] AS MultiLineString)), ST_IsValidDetail(CAST([] AS MultiLineString), 1);
SELECT ST_IsValid(CAST([] AS Ring)), ST_IsValidReason(CAST([] AS Ring)), ST_IsValidDetail(CAST([] AS Ring), 1);
SELECT ST_IsValid(CAST([] AS Polygon)), ST_IsValidReason(CAST([] AS Polygon)), ST_IsValidDetail(CAST([] AS Polygon), 1);
SELECT ST_IsValid(CAST([] AS MultiPolygon)), ST_IsValidReason(CAST([] AS MultiPolygon)), ST_IsValidDetail(CAST([] AS MultiPolygon), 1);

-- A ring that does not repeat its first point is checked as if it were closed: in a Ring, a Polygon, a MultiPolygon and in a string.
SELECT ST_IsValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring));
SELECT ST_IsValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring));
SELECT ST_IsValid(CAST([(0, 0), (4, 0), (4, 4)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (4, 0), (4, 4)] AS Ring));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, 4), (2, 4), (2, 2)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(20, 20), (21, 20), (21, 21), (20, 21)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(20, 20), (21, 20), (21, 21), (20, 21)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (4, -4)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (4, -4)]] AS Polygon));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(5, 0), (6, 5), (5, 10), (4, 5)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(5, 0), (6, 5), (5, 10), (4, 5)]] AS Polygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 0), (30, 0), (30, 10)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 0), (30, 0), (30, 10)]]] AS MultiPolygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(2, 2), (4, 2), (4, 4), (2, 4)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(2, 2), (4, 2), (4, 4), (2, 4)]]] AS MultiPolygon));
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10))'), ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10))');
SELECT ST_IsValid('POLYGON((0 0,10 10,10 0,0 10))'), ST_IsValidReason('POLYGON((0 0,10 10,10 0,0 10))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10),(2 2,4 2,4 4,2 4))'), ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10),(2 2,4 2,4 4,2 4))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10)),((2 2,4 2,4 4,2 4)))'), ST_IsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10)),((2 2,4 2,4 4,2 4)))');

-- Rings and lines of too few points, and a polygon whose first ring has no points: such a ring does not exist,
-- so the next ring is the exterior one.
SELECT ST_IsValid(CAST([(1, 1)] AS Ring)), ST_IsValidReason(CAST([(1, 1)] AS Ring));
SELECT ST_IsValid(CAST([(1, 1), (2, 2)] AS Ring)), ST_IsValidReason(CAST([(1, 1), (2, 2)] AS Ring));
SELECT ST_IsValid(CAST([(1, 1), (2, 2), (1, 1)] AS Ring)), ST_IsValidReason(CAST([(1, 1), (2, 2), (1, 1)] AS Ring));
SELECT ST_IsValid(CAST([(1, 1), (1, 1), (2, 2), (2, 2)] AS Ring)), ST_IsValidReason(CAST([(1, 1), (1, 1), (2, 2), (2, 2)] AS Ring));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(3, 3)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(3, 3)]] AS Polygon));
SELECT ST_IsValid(CAST([[], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon)), ST_IsValidReason(CAST([[], [(2, 2), (4, 2), (4, 4), (2, 4)]] AS Polygon));
SELECT ST_IsValid(CAST([[]] AS Polygon)), ST_IsValidReason(CAST([[]] AS Polygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [], [[(20, 20), (21, 20)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [], [[(20, 20), (21, 20)]]] AS MultiPolygon));
SELECT ST_IsValid('LINESTRING(3 4)'), ST_IsValidReason('LINESTRING(3 4)');
SELECT ST_IsValid('POLYGON((1 1))'), ST_IsValidReason('POLYGON((1 1))');
SELECT ST_IsValid('POLYGON((0 0,1 1,0 0))'), ST_IsValidReason('POLYGON((0 0,1 1,0 0))');
SELECT ST_IsValid('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 6,5 5)))'), ST_IsValidReason('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 6,5 5)))');
SELECT ST_IsValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,4 4))'), ST_IsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,4 4))');

-- NaN and infinite coordinates. A Point with a NaN coordinate is the empty point: it is valid.
SELECT ST_IsValid(CAST((nan, 1) AS Point)), ST_IsValidReason(CAST((nan, 1) AS Point)), ST_IsValidReason(CAST((nan, 1) AS Point), 1), ST_IsValidDetail(CAST((nan, 1) AS Point));
SELECT ST_IsValid(CAST((nan, nan) AS Point)), ST_IsValidReason(CAST((nan, nan) AS Point)), ST_IsValidReason(CAST((nan, nan) AS Point), 1), ST_IsValidDetail(CAST((nan, nan) AS Point));
SELECT ST_IsValid('POINT(nan 1)'), ST_IsValidReason('POINT(nan 1)'), ST_IsValidReason('POINT(nan 1)', 1), ST_IsValidDetail('POINT(nan 1)');
SELECT ST_IsValid(CAST((inf, 1) AS Point)), ST_IsValidReason(CAST((inf, 1) AS Point)), ST_IsValidReason(CAST((inf, 1) AS Point), 1), ST_IsValidDetail(CAST((inf, 1) AS Point));
SELECT ST_IsValid(CAST((1, -inf) AS Point)), ST_IsValidReason(CAST((1, -inf) AS Point)), ST_IsValidReason(CAST((1, -inf) AS Point), 1), ST_IsValidDetail(CAST((1, -inf) AS Point));
SELECT ST_IsValid(CAST([(0, 0), (nan, 1)] AS MultiPoint)), ST_IsValidReason(CAST([(0, 0), (nan, 1)] AS MultiPoint)), ST_IsValidReason(CAST([(0, 0), (nan, 1)] AS MultiPoint), 1), ST_IsValidDetail(CAST([(0, 0), (nan, 1)] AS MultiPoint));
SELECT ST_IsValid(CAST([(0, 0), (1, -inf)] AS MultiPoint)), ST_IsValidReason(CAST([(0, 0), (1, -inf)] AS MultiPoint)), ST_IsValidReason(CAST([(0, 0), (1, -inf)] AS MultiPoint), 1), ST_IsValidDetail(CAST([(0, 0), (1, -inf)] AS MultiPoint));
SELECT ST_IsValid(CAST([(0, 0), (1, 1), (inf, 2)] AS LineString)), ST_IsValidReason(CAST([(0, 0), (1, 1), (inf, 2)] AS LineString)), ST_IsValidReason(CAST([(0, 0), (1, 1), (inf, 2)] AS LineString), 1), ST_IsValidDetail(CAST([(0, 0), (1, 1), (inf, 2)] AS LineString));
SELECT ST_IsValid(CAST([(nan, 0), (nan, 0)] AS LineString)), ST_IsValidReason(CAST([(nan, 0), (nan, 0)] AS LineString)), ST_IsValidReason(CAST([(nan, 0), (nan, 0)] AS LineString), 1), ST_IsValidDetail(CAST([(nan, 0), (nan, 0)] AS LineString));
SELECT ST_IsValid(CAST([[(0, 0), (1, 1)], [(2, 2), (3, nan)]] AS MultiLineString)), ST_IsValidReason(CAST([[(0, 0), (1, 1)], [(2, 2), (3, nan)]] AS MultiLineString)), ST_IsValidReason(CAST([[(0, 0), (1, 1)], [(2, 2), (3, nan)]] AS MultiLineString), 1), ST_IsValidDetail(CAST([[(0, 0), (1, 1)], [(2, 2), (3, nan)]] AS MultiLineString));
SELECT ST_IsValid(CAST([(0, 0), (10, 0), (inf, 10)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 0), (inf, 10)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (10, 0), (inf, 10)] AS Ring), 1), ST_IsValidDetail(CAST([(0, 0), (10, 0), (inf, 10)] AS Ring));
SELECT ST_IsValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, nan)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, nan)]] AS Polygon)), ST_IsValidReason(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, nan)]] AS Polygon), 1), ST_IsValidDetail(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(2, 2), (4, 2), (4, nan)]] AS Polygon));
SELECT ST_IsValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 20), (21, 20), (-inf, 21)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 20), (21, 20), (-inf, 21)]]] AS MultiPolygon)), ST_IsValidReason(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 20), (21, 20), (-inf, 21)]]] AS MultiPolygon), 1), ST_IsValidDetail(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(20, 20), (21, 20), (-inf, 21)]]] AS MultiPolygon));
SELECT ST_IsValid(CAST([(inf, 1)] AS Ring)), ST_IsValidReason(CAST([(inf, 1)] AS Ring)), ST_IsValidReason(CAST([(inf, 1)] AS Ring), 1), ST_IsValidDetail(CAST([(inf, 1)] AS Ring));
SELECT ST_IsValid('POLYGON((0 0,1e400 0,1 1,0 0))'), ST_IsValidReason('POLYGON((0 0,1e400 0,1 1,0 0))'), ST_IsValidReason('POLYGON((0 0,1e400 0,1 1,0 0))', 1), ST_IsValidDetail('POLYGON((0 0,1e400 0,1 1,0 0))');

-- Arguments that are not constants.
SELECT ST_IsValid(g), ST_IsValid(g, 1), ST_IsValidReason(g), ST_IsValidReason(g, 1) FROM (SELECT arrayJoin(['POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0 0,10 10,10 0,0 10,0 0))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 'POINT(1 2)', 'POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 'LINESTRING(0 0,0 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))', 'POLYGON EMPTY', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,2 4,3 2,5 5),(5 5,8 4,7 2,5 5),(3 2,7 2,5 1,3 2))', 'MULTIPOINT((1 1),(2 2))', 'POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))']) AS g);
SELECT ST_IsValidDetail(g), ST_IsValidDetail(g, 1) FROM (SELECT arrayJoin(['POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0 0,10 10,10 0,0 10,0 0))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 'POINT(1 2)', 'POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 'LINESTRING(0 0,0 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))', 'POLYGON EMPTY', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,2 4,3 2,5 5),(5 5,8 4,7 2,5 5),(3 2,7 2,5 1,3 2))', 'MULTIPOINT((1 1),(2 2))', 'POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))']) AS g);
SELECT ST_IsValid(readWKT(g)), ST_IsValidReason(readWKT(g)), ST_IsValidDetail(readWKT(g), 1) FROM (SELECT arrayJoin(['POLYGON((0 0,10 0,10 10,0 10,0 0))', 'POLYGON((0 0,10 10,10 0,0 10,0 0))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(0 5,5 0,5 5,0 5))', 'POINT(1 2)', 'POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 'LINESTRING(0 0,0 0)', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(4 4,6 4,6 6,4 6,4 4))', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,2 4,3 2,5 5),(5 5,8 4,7 2,5 5),(3 2,7 2,5 1,3 2))', 'MULTIPOINT((1 1),(2 2))', 'POLYGON((0 0,20 0,20 20,0 20,0 0),(5 5,10 10,5 15,15 15,10 10,15 5,5 5))']) AS g);
SELECT number, ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', number), ST_IsValidReason('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', number), ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', number) FROM numbers(4);
SELECT ST_IsValid(materialize('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))'), toInt8(number) - 2), ST_IsValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring), toUInt64(number)) FROM numbers(4);
SELECT number, ST_IsValid(CAST([(0, 0), (4, 0), (4, 4), (2 * number, 3)] AS Ring)), ST_IsValidReason(CAST([(0, 0), (4, 0), (4, 4), (2 * number, 3)] AS Ring)), ST_IsValidDetail(CAST([[(0, 0), (4, 0), (4, 4), (2 * number, 3)]] AS Polygon)) FROM numbers(5);
SELECT ST_IsValid(CAST((number, if(number = 1, nan, 0)) AS Point)), ST_IsValidReason(CAST((number, if(number = 2, inf, 0)) AS Point)), ST_IsValidReason(CAST([(0, 0), (number, 0)] AS LineString)) FROM numbers(3);
SELECT ST_IsValid(g), ST_IsValidReason(g), ST_IsValidReason(g, 1), ST_IsValidDetail(g) FROM (SELECT arrayJoin(['POINT(1 2)', NULL, 'LINESTRING(0 0,0 0)']) AS g);
SELECT ST_IsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', if(number = 1, NULL, number)), ST_IsValidDetail('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', if(number = 1, NULL, number)) FROM numbers(4);
SELECT count(), sum(ST_IsValid(CAST([(0, 0), (number + 1, if(number % 3 = 0, number + 1, 0)), (number + 1, if(number % 3 = 0, 0, number + 1)), (0, number + 1)] AS Ring))), countIf(ST_IsValidReason(CAST([[(0, 0), (number + 1, if(number % 3 = 0, number + 1, 0)), (number + 1, if(number % 3 = 0, 0, number + 1)), (0, number + 1)]] AS Polygon)) = 'Valid Geometry'), countIf(ST_IsValidReason(CAST([[(0, 0), (number + 1, if(number % 3 = 0, number + 1, 0)), (number + 1, if(number % 3 = 0, 0, number + 1)), (0, number + 1)]] AS Polygon), 0) = 'Self-intersection') FROM numbers(1000);
SELECT number, ST_IsValid(r), ST_IsValidReason(r, 0) FROM (SELECT number, CAST(arrayConcat(arrayMap(i -> (toFloat64(i), toFloat64(i % 2)), range(if(number % 2 = 0, 5000, 5))), [(4999., -2.), (0., if(number = 3, 0.5, -2.))]) AS Ring) AS r FROM numbers(6));

-- The examples of the documentation.
SELECT geometryIsValid('POLYGON((0 0,10 0,10 10,0 10,0 0))') AS square, geometryIsValid('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS crosses_itself;
SELECT geometryIsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))') AS by_default, geometryIsValid('POLYGON((0 0,0 10,10 10,10 0,5 0,7 3,3 3,5 0,0 0))', 1) AS with_the_flag;
SELECT geometryIsValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring)) AS valid;
SELECT geometryIsValidReason('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS reason;
SELECT geometryIsValidReason('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))') AS hole, geometryIsValidReason('LINESTRING(0 0,1 1)') AS line;
SELECT geometryIsValidReason('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,4 2,4 4,2 4,2 2)))', 0) AS reason;
SELECT geometryIsValidDetail('POLYGON((0 0,10 10,10 0,0 10,0 0))') AS detail;
SELECT geometryIsValidDetail('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,21 20,21 21,20 21,20 20))') AS detail, detail.valid, detail.reason, detail.location;
SELECT geometryIsValidDetail('POINT(1 2)') AS detail;

-- Arguments that are not accepted.
SELECT ST_IsValid('abc'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_IsValidReason('POLYGON((0 0,1 1'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_IsValidDetail(''); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_IsValid(unhex('0101')); -- { serverError INCORRECT_DATA }
SELECT ST_IsValid('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError BAD_ARGUMENTS }
SELECT ST_IsValidReason('CIRCULARSTRING(0 0,1 1,2 0)'); -- { serverError BAD_ARGUMENTS }
SELECT ST_IsValid(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_IsValid('POINT(1 2)', 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_IsValidReason(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_IsValidDetail('POINT(1 2)', 1, 2); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_IsValid(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_IsValid('POINT(1 2)', 1.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_IsValidReason('POINT(1 2)', '1'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_IsValidDetail('POINT(1 2)', 'POINT(1 2)'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_IsValidDetail([1, 2]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
