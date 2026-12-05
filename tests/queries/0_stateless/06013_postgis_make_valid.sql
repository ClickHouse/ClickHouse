-- `makeValid` (`ST_MakeValid`): a valid geometry made of one that is not valid, by the lines of its rings (the method
-- `linework`, the default) or by the meaning of its rings (the method `structure`).

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7.

-- Valid geometries of every type. The method `linework` returns them as they are; the method `structure` removes repeated points and turns the rings.
SELECT ST_AsText(ST_MakeValid('POINT(1 2)'));
SELECT ST_AsText(ST_MakeValid('POINT(1 2)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POINT(1 2)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT((1 2),(1 2),(3 4))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT((1 2),(1 2),(3 4))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT((1 2),(1 2),(3 4))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,10 10,0 10,10 0)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,10 10,0 10,10 0)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,10 10,0 10,10 0)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,2 2,2 2,3 3)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,2 2,2 2,3 3)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,2 2,2 2,3 3)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10),(0 10,10 0),(0 0,10 10))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10),(0 10,10 0),(0 0,10 10))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10),(0 10,10 0),(0 0,10 10))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,0 10,10 10,10 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,0 10,10 10,10 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,0 10,10 10,10 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 4,4 4,4 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,4 2,2 4,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,4 2,2 4,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,4 2,2 4,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,10 10,0 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,10 10,0 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,10 10,0 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 0,10 0,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 0,10 0,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 0,10 0,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 10,20 10,20 20,10 20,10 10)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 10,20 10,20 20,10 20,10 10)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 10,20 10,20 20,10 20,10 10)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((4 4,6 4,6 6,4 6,4 4)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)))', 'method=structure keepcollapsed=true'));

-- Empty geometries.
SELECT ST_AsText(ST_MakeValid('POINT EMPTY'));
SELECT ST_AsText(ST_MakeValid('POINT EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POINT EMPTY', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT EMPTY'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOINT EMPTY', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('LINESTRING EMPTY'));
SELECT ST_AsText(ST_MakeValid('LINESTRING EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING EMPTY', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING EMPTY'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING EMPTY', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON EMPTY'));
SELECT ST_AsText(ST_MakeValid('POLYGON EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON EMPTY', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON EMPTY'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON EMPTY', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON EMPTY', 'method=structure keepcollapsed=true'));

-- A ring that crosses itself, touches itself or goes around several times.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((10 10,10 0,0 10,0 0,10 10))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((10 10,10 0,0 10,0 0,10 10))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((10 10,10 0,0 10,0 0,10 10))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 4,0 0))'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 4,0 0))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 4,0 0))', 'method=structure keepcollapsed=true'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,10 0,10 10,5 5,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,10 0,10 10,5 5,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,10 0,10 10,5 5,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,0 10,10 10,5 5,10 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,0 10,10 10,5 5,10 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,5 5,0 10,10 10,5 5,10 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 10,6 -8,-10 3,10 3,-6 -8,0 10))'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 10,6 -8,-10 3,10 3,-6 -8,0 10))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 10,6 -8,-10 3,10 3,-6 -8,0 10))', 'method=structure keepcollapsed=true'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((10 0,-9 4,6 -8,-2 10,-2 -10,6 8,-9 -4,10 0))'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((10 0,-9 4,6 -8,-2 10,-2 -10,6 8,-9 -4,10 0))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((10 0,-9 4,6 -8,-2 10,-2 -10,6 8,-9 -4,10 0))', 'method=structure keepcollapsed=true'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,10 0,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,10 0,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,10 0,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,0 10,10 10,10 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,0 10,10 10,10 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,0 10,10 10,10 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 2,8 2,8 8,2 8,2 -2,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 2,8 2,8 8,2 8,2 -2,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 2,8 2,8 8,2 8,2 -2,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,2 2,2 4,4 4,4 2,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,2 2,2 4,4 4,4 2,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0,2 2,2 4,4 4,4 2,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 5,7 7,3 7,5 5,5 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 5,7 7,3 7,5 5,5 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 5,10 10,0 10,5 5,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 5,10 10,0 10,5 5,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 5,10 10,0 10,5 5,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,12 12,12 8,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,12 12,12 8,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,12 12,12 8,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,0 2,10 2,0 4,10 4,0 6,10 6,0 8,10 8,0 0))'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,0 2,10 2,0 4,10 4,0 6,10 6,0 8,10 8,0 0))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,0 2,10 2,0 4,10 4,0 6,10 6,0 8,10 8,0 0))', 'method=structure keepcollapsed=true'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((-10 -10,0 0,0 -10,-10 0,-10 -10))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((-10 -10,0 0,0 -10,-10 0,-10 -10))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((-10 -10,0 0,0 -10,-10 0,-10 -10))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0.1 0.1,0.7 0.9,0.9 0.2,0.2 0.8,0.1 0.1))'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0.1 0.1,0.7 0.9,0.9 0.2,0.2 0.8,0.1 0.1))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0.1 0.1,0.7 0.9,0.9 0.2,0.2 0.8,0.1 0.1))', 'method=structure keepcollapsed=true'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,1e15 1e15,1e15 0,0 1e15,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,1e15 1e15,1e15 0,0 1e15,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,1e15 1e15,1e15 0,0 1e15,0 0))', 'method=structure keepcollapsed=true'));

-- A ring with a spike, with a part without a width, or along itself.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,15 5,10 5,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,15 5,10 5,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,5 5,10 5,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,5 5,10 5,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,-5 -5,0 0,10 0,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,-5 -5,0 0,10 0,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,-5 5,10 5,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,-5 5,10 5,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 4,5 4,5 6,10 6,10 10,0 10,0 6,5 6,5 4,0 4,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 4,5 4,5 6,10 6,10 10,0 10,0 6,5 6,5 4,0 4,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,4 0,4 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,4 0,4 10,0 10,0 0))', 'method=structure keepcollapsed=true'));

-- Holes: outside of the exterior ring, across it, along it, equal to it, around it; holes that overlap, are nested, are equal, have a common edge, cut the polygon; holes that are not valid themselves.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,30 20,30 30,20 30,20 20))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,30 20,30 30,20 30,20 20))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(20 20,30 20,30 30,20 30,20 20))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 15,5 15,5 5))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 15,5 15,5 5))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 15,5 15,5 5))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 2,4 2,4 6,0 6,0 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 2,4 2,4 6,0 6,0 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(10 2,14 2,14 6,10 6,10 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(10 2,14 2,14 6,10 6,10 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,10 0,10 10,0 10,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(-1 -1,11 -1,11 11,-1 11,-1 -1))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(-1 -1,11 -1,11 11,-1 11,-1 -1))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(-1 -1,11 -1,11 11,-1 11,-1 -1))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,7 5,5 10,3 5,5 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,7 5,5 10,3 5,5 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 0,7 5,5 10,3 5,5 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 10,3 7,7 7,5 10))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 10,3 7,7 7,5 10))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 10,3 7,7 7,5 10))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,6 2,6 6,2 6,2 2),(4 4,8 4,8 8,4 8,4 4))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,6 2,6 6,2 6,2 2),(4 4,8 4,8 8,4 8,4 4))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,6 2,6 6,2 6,2 2),(4 4,8 4,8 8,4 8,4 4))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(4 4,6 4,6 6,4 6,4 4))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(4 4,6 4,6 6,4 6,4 4))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(4 4,6 4,6 6,4 6,4 4))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(2 2,4 2,4 4,2 4,2 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(2 2,4 2,4 4,2 4,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,4 2,4 4,2 4,2 2),(2 2,4 2,4 4,2 4,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,5 2,5 6,2 6,2 2),(5 2,8 2,8 6,5 6,5 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,5 2,5 6,2 6,2 2),(5 2,8 2,8 6,5 6,5 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 5,5 2,8 5,5 4,2 5),(2 5,5 6,8 5,5 8,2 5))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 5,5 2,8 5,5 4,2 5),(2 5,5 6,8 5,5 8,2 5))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 5,5 2,8 5,5 4,2 5),(2 5,5 6,8 5,5 8,2 5))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 8,8 2,2 8,2 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 8,8 2,2 8,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 8,8 2,2 8,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,5 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,5 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,5 5,5 5,5 5))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,5 5,5 5,5 5))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(5 2,5 8,5 5,5 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(5 2,5 8,5 5,5 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0),(1 4,3 5,1 6,1 4))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0),(1 4,3 5,1 6,1 4))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0),(1 4,3 5,1 6,1 4))', 'method=structure keepcollapsed=true'));

-- A polygon without an area.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,10 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,10 0,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,10 0,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,3 3,3 3,3 3))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,3 3,3 3,3 3))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,3 3,3 3,3 3))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0),(1 1,2 1,2 2,1 1))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0),(1 1,2 1,2 2,1 1))', 'method=structure keepcollapsed=true'));

-- Multi-polygons: polygons that overlap, are equal, are nested, have a common edge; polygons that are not valid themselves or have no area.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)),((0 0,10 0,10 10,0 10,0 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,8 2,8 8,2 8,2 2)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,8 2,8 8,2 8,2 2)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((2 2,8 2,8 8,2 8,2 2)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,20 0,20 20,0 20,0 0)),((2 2,18 2,18 18,2 18,2 2)),((4 4,8 4,8 8,4 8,4 4)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,20 0,20 20,0 20,0 0)),((2 2,18 2,18 18,2 18,2 2)),((4 4,8 4,8 8,4 8,4 4)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,20 0,20 20,0 20,0 0)),((2 2,18 2,18 18,2 18,2 2)),((4 4,8 4,8 8,4 8,4 4)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 0,20 0,20 10,10 10,10 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 0,20 0,20 10,10 10,10 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 2,20 2,20 8,10 8,10 2)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 2,20 2,20 8,10 8,10 2)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 10,10 0,0 10,0 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((1 1,9 1,9 9,1 9,1 1)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((1 1,9 1,9 9,1 9,1 1)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2)),((1 1,9 1,9 9,1 9,1 1)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,13 0,13 13,0 13,0 0)),((10 0,23 0,23 13,10 13,10 0)),((0 10,13 10,13 23,0 23,0 10)),((10 10,23 10,23 23,10 23,10 10)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,13 0,13 13,0 13,0 0)),((10 0,23 0,23 13,10 13,10 0)),((0 10,13 10,13 23,0 23,0 10)),((10 10,23 10,23 23,10 23,10 10)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 5,20 5,10 5,0 5)),((5 0,15 0,15 10,5 10,5 0)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((0 0,10 10,5 5,0 0)),((20 20,30 20,25 20,20 20)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((0 0,10 10,5 5,0 0)),((20 20,30 20,25 20,20 20)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((0 0,10 10,5 5,0 0)),((20 20,30 20,25 20,20 20)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((5 -5,5 5,5 0,5 -5)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((5 -5,5 5,5 0,5 -5)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((5 -5,5 5,5 0,5 -5)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((3 3,3 3,3 3,3 3)),((1 1,1 1,1 1,1 1)),((3 3,3 3,3 3,3 3)),((2 2,2 2,2 2,2 2)))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((3 3,3 3,3 3,3 3)),((1 1,1 1,1 1,1 1)),((3 3,3 3,3 3,3 3)),((2 2,2 2,2 2,2 2)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((3 3,3 3,3 3,3 3)))', 'method=structure'));

-- Lines: a line is not valid only if it has no two different points.
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,1 1)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,1 1)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(1 1,1 1,1 1)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(2 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((7 7,7 7),(1 1,1 1),(7 7,7 7),(5 5,5 5))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((7 7,7 7),(1 1,1 1),(7 7,7 7),(5 5,5 5))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10,0 10,10 0),(2 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(0 0,1 1),(2 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,5 0,20 0),(2 2,2 2))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,10 10,0 0,-5 -5),(2 2,2 2))', 'method=structure'));

-- The first ring is one point: PostGIS returns NULL if the point is not on the other rings.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((4 5,4 5,4 5,4 5)),((-1 3,3 3,3 7,-1 7,-1 3)))', 'method=structure'));

-- A hole without an area is united with the polygon, which changes the order of its parts.
SELECT ST_AsText(ST_MakeValid('POLYGON((1 7,1 2,2 1,2 1,4 0,1 7),(0 3,2 3,2 5,0 5,0 3))', 'method=structure'), 9);
SELECT ST_AsText(ST_MakeValid('POLYGON((1 7,1 2,2 1,2 1,4 0,1 7),(0 3,2 3,2 5,0 5,0 3),(5 12,5 12,3 10,5 12))', 'method=structure'), 9);

-- Points with a NaN coordinate are removed.
SELECT ST_AsText(ST_MakeValid('POINT(nan 1)'));
SELECT ST_AsText(ST_MakeValid('POINT(nan 1)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,nan 1,1 1)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,nan 1,1 1)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,nan 1)'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,nan 1)', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('LINESTRING(0 0,nan 1)', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,nan 1,1 1,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,nan 1,1 1,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,nan 1,1 1,0 0))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,nan 5,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,nan 5,10 10,0 10,0 0))', 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,nan 2,2 2,1 1))', 'method=structure'));

-- The parameters: the names and the values in any letter case, in any order, separated by spaces; the first one of repeated names counts; unknown names are skipped; `keepcollapsed` has no effect on the method `linework`.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', ''));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=linework'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'METHOD=STRUCTURE'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'Method=Linework'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'keepcollapsed=true method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'method=structure  keepcollapsed=TRUE '));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', ' method=structure keepcollapsed=false'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'method=structure KeepCollapsed=True'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'method=linework keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0))', 'keepcollapsed=true keepcollapsed=false method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure method=linework'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=linework method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'foo=bar method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure foo=bar'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure method=wrong'));

-- The queries for which PostGIS returns a GEOMETRYCOLLECTION of polygons, lines and points. The function returns the parts
-- of the highest dimension, so the reference is the result of PostGIS reduced to them, as `ST_CollectionExtract` does it.

-- A ring that crosses itself, touches itself or goes around several times.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 5,7 7,3 7,5 5,5 10,0 10,0 0))'));

-- A ring with a spike, with a part without a width, or along itself.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,15 5,10 5,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,5 5,10 5,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,-5 -5,0 0,10 0,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 5,-5 5,10 5,10 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 4,5 4,5 6,10 6,10 10,0 10,0 6,5 6,5 4,0 4,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,5 10,5 0,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,4 0,4 10,0 10,0 0))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,1 3,5 0,5 6,2 3,3 5,4 4,1 3,5 0,1 2,5 3,3 3))'), 9);

-- Holes: outside of the exterior ring, across it, along it, equal to it, around it; holes that overlap, are nested, are equal, have a common edge, cut the polygon; holes that are not valid themselves.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(0 2,4 2,4 6,0 6,0 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(10 2,14 2,14 6,10 6,10 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,5 2,5 6,2 6,2 2),(5 2,8 2,8 6,5 6,5 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,5 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,5 5,5 5,5 5))'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2),(5 2,5 8,5 5,5 2))'));

-- A polygon without an area.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 0,5 0,0 0),(1 1,2 1,2 2,1 1))'));

-- Multi-polygons: polygons that overlap, are equal, are nested, have a common edge; polygons that are not valid themselves or have no area.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 0,20 0,20 10,10 10,10 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((10 2,20 2,20 8,10 8,10 2)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,13 0,13 13,0 13,0 0)),((10 0,23 0,23 13,10 13,10 0)),((0 10,13 10,13 23,0 23,0 10)),((10 10,23 10,23 23,10 23,10 10)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((20 0,30 0,30 10,20 10,20 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((20 0,30 0,30 10,20 10,20 0)))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 5,20 5,10 5,0 5)),((5 0,15 0,15 10,5 10,5 0)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((3 3,3 3,3 3,3 3)),((1 1,1 1,1 1,1 1)),((3 3,3 3,3 3,3 3)),((2 2,2 2,2 2,2 2)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((3 3,3 3,3 3,3 3)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 0,10 0,5 0,0 0)),((3 3,3 3,3 3,3 3)))', 'method=structure keepcollapsed=true'));

-- Lines: a line is not valid only if it has no two different points.
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(2 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(2 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((7 7,7 7),(1 1,1 1),(7 7,7 7),(5 5,5 5))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10,0 10,10 0),(2 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 10,0 10,10 0),(2 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(0 0,1 1),(2 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,1 1),(0 0,1 1),(2 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,5 0,20 0),(2 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,5 0,20 0),(2 2,2 2))', 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,10 10,0 0,-5 -5),(2 2,2 2))'));
SELECT ST_AsText(ST_MakeValid('MULTILINESTRING((0 0,10 0,10 10,0 0,-5 -5),(2 2,2 2))', 'method=structure keepcollapsed=true'));

-- The first ring is one point: PostGIS returns NULL if the point is not on the other rings.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((-1 3,3 3,3 7,-1 7,-1 3)),((4 5,4 5,4 5,4 5)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((3 5,3 5,3 5,3 5)),((-1 3,3 3,3 7,-1 7,-1 3)))'));
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((4 5,4 5,4 5,4 5)),((-1 3,3 3,3 7,-1 7,-1 3)))', 'method=structure keepcollapsed=true'));

-- Points with a NaN coordinate are removed.
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,nan 2,2 2,1 1))'));

-- The results that are not the ones of PostGIS, each for the reason that is written before the query.

-- A ring with a spike, with a part without a width, or along itself.
-- The ring passes along a segment twice in one direction: PostGIS returns two polygons with a common edge (not valid).
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,1 3,5 0,5 6,2 3,3 5,4 4,1 3,5 0,1 2,5 3,3 3))', 'method=structure'), 9);
-- The ring passes along a segment twice in one direction: PostGIS returns two polygons with a common edge (not valid).
SELECT ST_AsText(ST_MakeValid('POLYGON((3 3,1 3,5 0,5 6,2 3,3 5,4 4,1 3,5 0,1 2,5 3,3 3))', 'method=structure keepcollapsed=true'), 9);

-- Multi-polygons: polygons that overlap, are equal, are nested, have a common edge; polygons that are not valid themselves or have no area.
-- A polygon and a line that is left of another polygon: PostGIS adds the points where the line meets the polygon to it.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((0 5,20 5,10 5,0 5)),((5 0,15 0,15 10,5 10,5 0)))', 'method=structure keepcollapsed=true'));

-- The first ring is one point: PostGIS returns NULL if the point is not on the other rings.
-- The first ring is one point that is not on the other rings: PostGIS returns NULL.
SELECT ST_AsText(ST_MakeValid('MULTIPOLYGON(((4 5,4 5,4 5,4 5)),((-1 3,3 3,3 7,-1 7,-1 3)))'));
-- The first ring is one point that is not on the other rings: PostGIS returns NULL.
SELECT ST_AsText(ST_MakeValid('POLYGON((1 5,1 5,1 5,1 5),(-1 3,3 3,3 7,-1 7,-1 3))'));

-- The queries of ClickHouse only: the data types, values of the geometry data types, rings that are not closed,
-- NaN and infinite coordinates, arguments that are not constants, NULL, errors.

-- The type of the result is `Geometry`, whatever the type of the argument is: the type of the value depends on the data.
SELECT toTypeName(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))')), toTypeName(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure')), toTypeName(ST_MakeValid(readWKT('POLYGON((0 0,10 10,10 0,0 10,0 0))'))), toTypeName(ST_MakeValid(readWKTPolygon('POLYGON((0 0,10 10,10 0,0 10,0 0))'))), toTypeName(ST_MakeValid(CAST((1, 2) AS Point))), toTypeName(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring), 'method=structure')), toTypeName(ST_MakeValid(CAST('POINT(1 2)' AS Nullable(String))));

-- The names: the function and its alias, which is found in any letter case.
SELECT ST_AsText(makeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))')), ST_AsText(makeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure')), ST_AsText(st_makevalid('POLYGON((0 0,10 10,10 0,0 10,0 0))')), ST_AsText(ST_MAKEVALID('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure'));

-- Values of every geometry data type and of `Geometry`. A `Ring` is a polygon without holes.
SELECT ST_AsText(ST_MakeValid(CAST((1, 2) AS Point))), ST_AsText(ST_MakeValid(CAST((1, 2) AS Point), 'method=structure')), ST_AsText(ST_MakeValid(CAST((1, 2) AS Point), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint))), ST_AsText(ST_MakeValid(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(1, 2), (1, 2), (3, 4)] AS MultiPoint), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (0, 10), (10, 0)] AS LineString))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (0, 10), (10, 0)] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (0, 10), (10, 0)] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(3, 4), (3, 4)] AS LineString))), ST_AsText(ST_MakeValid(CAST([(3, 4), (3, 4)] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(3, 4), (3, 4)] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString))), ST_AsText(ST_MakeValid(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[(0, 0), (1, 1)], [(2, 2), (2, 2)]] AS MultiLineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]] AS Polygon))), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]] AS Polygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]] AS Polygon), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]]] AS MultiPolygon))), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]]] AS MultiPolygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]], [[(5, 5), (15, 5), (15, 15), (5, 15), (5, 5)]]] AS MultiPolygon), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(readWKTPolygon('POLYGON((0 0,10 10,10 0,0 10,0 0))'))), ST_AsText(ST_MakeValid(readWKTPolygon('POLYGON((0 0,10 10,10 0,0 10,0 0))'), 'method=structure')), ST_AsText(ST_MakeValid(readWKTPolygon('POLYGON((0 0,10 10,10 0,0 10,0 0))'), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'))), ST_AsText(ST_MakeValid(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'), 'method=structure')), ST_AsText(ST_MakeValid(readWKTMultiPolygon('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(readWKT('POLYGON((0 0,10 10,10 0,0 10,0 0))'))), ST_AsText(ST_MakeValid(readWKT('POLYGON((0 0,10 10,10 0,0 10,0 0))'), 'method=structure')), ST_AsText(ST_MakeValid(readWKT('POLYGON((0 0,10 10,10 0,0 10,0 0))'), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(readWKT('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'))), ST_AsText(ST_MakeValid(readWKT('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'), 'method=structure')), ST_AsText(ST_MakeValid(readWKT('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))'), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(readWKT('LINESTRING(3 4,3 4)'))), ST_AsText(ST_MakeValid(readWKT('LINESTRING(3 4,3 4)'), 'method=structure')), ST_AsText(ST_MakeValid(readWKT('LINESTRING(3 4,3 4)'), 'method=structure keepcollapsed=true'));

-- A ring whose last point is not its first point is closed.
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (10, 0), (0, 10)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(5, 5), (15, 5), (15, 15), (5, 15)]] AS Polygon))), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(5, 5), (15, 5), (15, 15), (5, 15)]] AS Polygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 0), (10, 10), (0, 10)], [(5, 5), (15, 5), (15, 15), (5, 15)]] AS Polygon), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(5, 5), (15, 5), (15, 15), (5, 15)]]] AS MultiPolygon))), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(5, 5), (15, 5), (15, 15), (5, 15)]]] AS MultiPolygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 0), (10, 10), (0, 10)]], [[(5, 5), (15, 5), (15, 15), (5, 15)]]] AS MultiPolygon), 'method=structure keepcollapsed=true'));

-- Rings and lines of too few points, and without points.
SELECT ST_AsText(ST_MakeValid(CAST([(3, 4)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(3, 4)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(3, 4)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(3, 4), (5, 6)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(3, 4), (5, 6)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(3, 4), (5, 6)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (10, 10)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(3, 4)] AS LineString))), ST_AsText(ST_MakeValid(CAST([(3, 4)] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(3, 4)] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([] AS LineString))), ST_AsText(ST_MakeValid(CAST([] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([] AS Polygon))), ST_AsText(ST_MakeValid(CAST([] AS Polygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([] AS Polygon), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)], []] AS Polygon))), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)], []] AS Polygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)], []] AS Polygon), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)]], [[(3, 4)]]] AS MultiPolygon))), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)]], [[(3, 4)]]] AS MultiPolygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[[(0, 0), (10, 10), (10, 0), (0, 10), (0, 0)]], [[(3, 4)]]] AS MultiPolygon), 'method=structure keepcollapsed=true'));

-- Points with a NaN or an infinite coordinate are removed. A `Point` with a NaN coordinate is the empty point.
SELECT ST_AsText(ST_MakeValid(CAST((nan, 1) AS Point))), ST_AsText(ST_MakeValid(CAST((nan, 1) AS Point), 'method=structure')), ST_AsText(ST_MakeValid(CAST((nan, 1) AS Point), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(1, 2), (nan, 1), (3, 4)] AS MultiPoint))), ST_AsText(ST_MakeValid(CAST([(1, 2), (nan, 1), (3, 4)] AS MultiPoint), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(1, 2), (nan, 1), (3, 4)] AS MultiPoint), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (inf, 1), (1, 1)] AS LineString))), ST_AsText(ST_MakeValid(CAST([(0, 0), (inf, 1), (1, 1)] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (inf, 1), (1, 1)] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (1, -inf)] AS LineString))), ST_AsText(ST_MakeValid(CAST([(0, 0), (1, -inf)] AS LineString), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (1, -inf)] AS LineString), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (inf, 5), (10, 10), (0, 10), (0, 0)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (inf, 5), (10, 10), (0, 10), (0, 0)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 0), (inf, 5), (10, 10), (0, 10), (0, 0)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (nan, nan), (10, 0), (0, 10), (0, 0)] AS Ring))), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (nan, nan), (10, 0), (0, 10), (0, 0)] AS Ring), 'method=structure')), ST_AsText(ST_MakeValid(CAST([(0, 0), (10, 10), (nan, nan), (10, 0), (0, 10), (0, 0)] AS Ring), 'method=structure keepcollapsed=true'));
SELECT ST_AsText(ST_MakeValid(CAST([[(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)], [(1, 1), (-inf, 2), (2, 2), (1, 1)]] AS Polygon))), ST_AsText(ST_MakeValid(CAST([[(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)], [(1, 1), (-inf, 2), (2, 2), (1, 1)]] AS Polygon), 'method=structure')), ST_AsText(ST_MakeValid(CAST([[(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)], [(1, 1), (-inf, 2), (2, 2), (1, 1)]] AS Polygon), 'method=structure keepcollapsed=true'));

-- Arguments that are not constants.
SELECT ST_AsText(ST_MakeValid(CAST([(0, 0), (2 * number + 2, 2 * number + 2), (2 * number + 2, 0), (0, 2 * number + 2), (0, 0)] AS Ring))) FROM numbers(3);
SELECT ST_AsText(ST_MakeValid(['POLYGON((0 0,10 10,10 0,0 10,0 0))', 'POLYGON((0 0,10 0,5 0,0 0))'][number % 2 + 1], ['method=linework', 'method=structure', 'method=structure keepcollapsed=true'][number % 3 + 1])) FROM numbers(6);
SELECT ST_AsText(ST_MakeValid(arrayJoin(['POINT(1 2)', 'LINESTRING(3 4,3 4)', 'POLYGON((0 0,10 10,10 0,0 10,0 0))', 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))', 'POLYGON EMPTY']), 'method=structure'));
SELECT ST_AsText(ST_MakeValid(g)), ST_AsText(ST_MakeValid(g, 'method=structure')) FROM (SELECT CAST(if(number = 1, NULL, 'POLYGON((0 0,10 10,10 0,0 10,0 0))') AS Nullable(String)) AS g FROM numbers(3));

-- NULL arguments.
SELECT ST_AsText(ST_MakeValid(CAST(NULL AS Nullable(String))));
SELECT ST_AsText(ST_MakeValid(CAST(NULL AS Nullable(String)), 'method=structure'));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', NULL));
SELECT ST_AsText(ST_MakeValid(NULL));

-- Errors: the parameters, the number and the types of the arguments, a text that is not a geometry.
SELECT ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=unknown'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method='); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure keepcollapsed=maybe'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'structure'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid('POLYGON((0 0,10 10,10 0,0 10,0 0))', 'method=structure keepcollapsed'); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid(materialize('POLYGON((0 0,10 10,10 0,0 10,0 0))'), materialize('method=unknown')); -- { serverError BAD_ARGUMENTS }
SELECT ST_MakeValid(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakeValid('POINT(1 2)', 'method=structure', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_MakeValid(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeValid('POINT(1 2)', 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_MakeValid('POLYGON((0 0,10 10'); -- { serverError CANNOT_PARSE_TEXT }
