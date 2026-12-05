-- `bufferCartesian` (`ST_Buffer`): the area within a distance of a geometry, and `offsetCurveCartesian` (`ST_OffsetCurve`):
-- the line at a distance from a line.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7.

-- The three forms: a distance, a distance with the number of segments in a quarter of a circle, a distance with parameters.
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('POINT(100 200)', 0.5, 1), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 3, 4), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 3, ''), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 0.001, 3), 9);
SELECT ST_AsText(ST_Buffer('POINT(500000 4500000)', 250, 3), 9);

-- Geometries of every type.
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(8 2))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(2 2))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(1 2))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,4 3,8 0,12 3)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 6, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 3, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 2, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', 4, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 0.5, 2), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 0.5), 9);

-- Empty geometries: an empty polygon, whatever the distance and the parameters are.
SELECT ST_AsText(ST_Buffer('POINT EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON EMPTY', 1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON EMPTY', -1), 9);
SELECT ST_AsText(ST_Buffer('POINT EMPTY', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING EMPTY', 1, 'side=left'), 9);
SELECT ST_AsText(ST_Buffer('POINT EMPTY', 1, 'bogus=1'), 9);

-- A zero and a negative distance. A point and a line give an empty polygon; a polygon shrinks, falls apart, disappears; a hole grows.
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 0), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', -1), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 0), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', -1), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', -1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 0), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', -1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', -1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', -5), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', -6), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', -1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', -2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', -1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', -1.5), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', -2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,4 0,4 1.5,6 1.5,6 0,10 0,10 4,6 4,6 2.5,4 2.5,4 4,0 4,0 0))', -0.25), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,4 0,4 1.5,6 1.5,6 0,10 0,10 4,6 4,6 2.5,4 2.5,4 4,0 4,0 0))', -0.5), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,4 0,4 1.5,6 1.5,6 0,10 0,10 4,6 4,6 2.5,4 2.5,4 4,0 4,0 0))', -1), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', -1), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', -2), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', -3), 9);

-- A zero distance returns the area of a polygon that is not valid.
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 10,10 0,0 10,0 0))', 0), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(5 5,15 5,15 15,5 15,5 5))', 0), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((5 5,15 5,15 15,5 15,5 5)))', 0), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,0 10,10 10,10 0,0 0))', 0), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 0,0 0))', 0), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,5 10,5 15,5 10,0 10,0 0))', 0), 9);

-- The number of segments in a quarter of a circle: less than 1 is 1.
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 1), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 0), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, -5), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 3), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=0'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=-5'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 1), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 3), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 1), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 3), 9);

-- The ends of a line.
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'endcap=round quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'endcap=butt'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'endcap=flat quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'endcap=square quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,4 3,8 0,12 3)', 0.5, 'endcap=flat join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1, 'endcap=square join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1, 'endcap=flat join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'endcap=square quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,1 2)', 1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,1 2)', 1, 'endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,1 2)', 1, 'endcap=flat'), 9);

-- The corners.
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=round quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=miter'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'join=bevel endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 4,4 4,4 10,0 10,0 0))', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 1, 'join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', -1, 'join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre mitre_limit=2'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre mitre_limit=20'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre miter_limit=1'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,0 1)', 1, 'join=mitre mitre_limit=3 endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=mitre mitre_limit=1'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=mitre mitre_limit=0'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=mitre mitre_limit=-1'), 9);

-- One side of a line: the left or the right side, looking along the line. The ends are flat.
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=left'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=right'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', -1, 'side=left'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', -1, 'side=right'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=both endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=left quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=right quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=left join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10)', 1, 'side=right join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,4 3,8 0,12 3)', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,4 3,8 0,12 3)', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=left endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 0, 'side=left'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=right side=right'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=right side=left'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'side=left side=both'), 9);

-- One side of a line that goes around a place or crosses itself: the largest piece that the line and the boundary of the buffer bound.
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 4, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 6, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 3)', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 3)', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 10,0 10,0 3)', 2, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 2, 'side=left join=bevel'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 3, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 1,10 1))', 2, 'side=left'), 9);

-- One side of a point and of a polygon: only the sign of the distance changes with `side=right`.
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'side=left quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'side=right quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', -1, 'side=right quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2))', 1, 'side=left quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', -1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 1, 'side=right join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 0.5, 'side=left join=mitre'), 9);

-- One side of several points, lines or polygons: every one is buffered on its own and the results are united, so the polygons come in another order than without a side.
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(8 2))', 1, 'quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(8 2))', 1, 'side=left quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((8 2),(1 2))', 1, 'side=left quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(8 2),(4 9))', -1, 'side=right quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(2 2))', 1, 'side=left quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((1 2),(1 2))', 1, 'side=left quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOINT((4 9),(8 2),(1 2),(8 9))', 1, 'side=left quad_segs=2'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5),(0 10,10 10))', 1, 'side=left'), 9);
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 10,10 10),(0 5,10 5),(0 0,10 0))', 1, 'side=right'), 9);
SELECT ST_AsText(ST_Buffer('MULTIPOLYGON(((6 0,10 0,10 4,6 4,6 0)),((0 0,4 0,4 4,0 4,0 0)))', 0.5, 'side=left join=mitre'), 9);

-- The text of the parameters: several spaces, a name that is repeated, numbers that are read as far as they are numbers.
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, '  quad_segs=2  '), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2 quad_segs=1'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=abc'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2abc'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2.9'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=+2'), 9);
SELECT ST_AsText(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2,endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre mitre_limit=2.5xyz'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre mitre_limit=abc'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'join=mitre mitre_limit=1e1'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,5 1,0 0))', 1, 'mitre_limit=2 join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1, 'join=bevel join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(1 2,8 2)', 1, 'endcap=flat endcap=square'), 9);

-- Large coordinates and small distances.
SELECT ST_AsText(ST_Buffer('POINT(500000 4500000)', 100, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(500000 4500000,500100 4500000,500100 4500050)', 10, 'join=mitre endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((500000 4500000,500100 4500000,500100 4500100,500000 4500100,500000 4500000))', -10), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0.001 0.001,0.002 0.001,0.002 0.002,0.001 0.002,0.001 0.001))', 0.0005, 'join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(-74.01 40.7,-74 40.71,-73.99 40.7)', 0.005, 'join=bevel endcap=flat'), 9);

-- The offset curve: the left side for a positive distance, the right side for a negative one; a zero distance returns the line.
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(1 2,8 2)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(1 2,8 2)', -1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(1 2,8 5)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, ''), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=bevel'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'join=bevel'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,4 3,8 0,12 3)', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,4 3,8 0,12 3)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,4 3,8 0,12 3)', 0.5), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,4 3,8 0,12 3)', -0.5), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,0 0,10 0,10 0,5 5)', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 0, 'bogus=1'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 0,10 10)', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0.1 0.2,10.3 7.7)', 1.3), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(500000 4500000,500100 4500000,500100 4500050)', -10, 'join=mitre'), 9);

-- The offset curve: the parameters. The number of segments in a quarter of a circle is at least 8.
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'quad_segs=8'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'quad_segs=9'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'quad_segs=0'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'quad_segs=abc'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,0 1)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,0 1)', -1, 'join=mitre mitre_limit=20'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,0 1)', -1, 'join=mitre miter_limit=1'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'join=miter'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -1, 'join=bevel join=mitre'), 9);

-- The offset curve falls apart where the line crosses itself or comes near itself, and disappears if the distance is too large.
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 0)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 0)', -1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 6), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 3)', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 3)', 4, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10,0 10,0 3)', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 2,0 2)', 1.5, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 2,0 2)', -1.5, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,0 0)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,5 0)', 1, 'join=mitre'), 9);

-- The offset curve of several lines, and of lines without a length.
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(0 5,10 5,10 9))', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0,10 5,5 5,5 -5),(20 0,30 0))', 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0))', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(3 3,3 3),(0 5,10 5,10 9))', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,0 0))', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(3 3,3 3)', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(3 3,3 3)', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(20 0,30 0))', 6), 9);

-- The offset curve with a zero distance is the geometry as it is, of any type, and so is the offset curve of an empty geometry, whatever the distance and the parameters are.
SELECT ST_AsText(ST_OffsetCurve('POINT(1 2)', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('POLYGON((0 0,10 0,10 10,0 10,0 0))', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((0 0,10 0),(3 3,3 3),(0 0,0 0,5 5))', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((3 3,3 3))', 0), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING((3 3,3 3))', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING EMPTY', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTILINESTRING EMPTY', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('POINT EMPTY', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('POLYGON EMPTY', 1), 9);
SELECT ST_AsText(ST_OffsetCurve('MULTIPOLYGON EMPTY', -1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING EMPTY', 1, 'bogus=1'), 9);
SELECT ST_AsText(ST_OffsetCurve('POINT EMPTY', 1, 'join=bogus'), 9);

-- Points that are so close that the square of the distance between them is rounded to zero (closer than 1e-162 or so) are one point.
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,1e-170 0,5 5)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,1e-162 1e-162)', 1, 'quad_segs=2 endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,1e-162 1e-162,2e-162 2e-162)', 1, 'quad_segs=2 endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,1e-170 0,0 1e-170,0 0))', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,1e-170 1e-170,0 0))', 0), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,1e-170 0,5 5)', 1, 'quad_segs=2 side=left'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,1e-170 0,5 5)', 1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,1e-170 0)', 1), 9);

-- A vertex that is nearer to the previous one than a hundredth of the distance, in a shallow concavity of the line, is skipped on that side of the line only (here on the right side of the first line and on the left side of the second one). The cap at the end of the line is made between the two sides, which arrive there along different segments.
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 'quad_segs=2 endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 'quad_segs=2 endcap=square'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 2), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', 1, 'quad_segs=2 endcap=flat'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', 1, 'quad_segs=2 endcap=square join=mitre'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 'quad_segs=2 side=right'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 'quad_segs=2 side=left'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', 1, 'quad_segs=2 side=right'), 9);
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', 1, 'quad_segs=2 side=left join=bevel'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', 1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10.004 0.003,10.5 -0.2)', -1, 'quad_segs=2'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', 1, 'quad_segs=2 join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10.004 -0.003,10.5 0.2)', -1, 'quad_segs=2'), 9);

-- The queries of ClickHouse only: the data types, the names, values of the geometry data types, rings that are not closed,
-- arguments that are not constants, NULL, the differences from PostGIS, errors.

-- The type of the result is `Geometry`, whatever the type of the argument is: the type of the value depends on the data.
SELECT toTypeName(ST_Buffer('POINT(1 2)', 1)), toTypeName(ST_Buffer('POINT(1 2)', 1, 2)), toTypeName(ST_Buffer('POINT(1 2)', 1, 'quad_segs=2')), toTypeName(ST_Buffer(CAST((1, 2) AS Point), 1)), toTypeName(ST_Buffer(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 1)), toTypeName(ST_Buffer(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 1)), toTypeName(ST_Buffer(CAST(NULL AS Nullable(String)), 1));
SELECT toTypeName(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1)), toTypeName(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre')), toTypeName(ST_OffsetCurve(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 1)), toTypeName(ST_OffsetCurve(readWKT('LINESTRING(0 0,10 0,10 10)'), 1)), toTypeName(ST_OffsetCurve(CAST(NULL AS Nullable(String)), 1));
SELECT ST_GeometryType(ST_Buffer('POINT(1 2)', 1)), ST_GeometryType(ST_Buffer('MULTIPOINT((1 2),(8 2))', 1)), ST_GeometryType(ST_Buffer('POINT EMPTY', 1)), ST_GeometryType(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1)), ST_GeometryType(ST_OffsetCurve('LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 1));

-- The names: the functions and their aliases, which are found in any letter case.
SELECT ST_AsText(bufferCartesian('LINESTRING(1 2,8 2)', 1, 'endcap=flat'), 9), ST_AsText(st_buffer('LINESTRING(1 2,8 2)', 1, 'endcap=flat'), 9), ST_AsText(ST_BUFFER('LINESTRING(1 2,8 2)', 1, 'endcap=flat'), 9);
SELECT ST_AsText(offsetCurveCartesian('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre'), 9), ST_AsText(st_offsetcurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre'), 9), ST_AsText(ST_OFFSETCURVE('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre'), 9);

-- Values of every geometry data type and of `Geometry`. A `Ring` is a polygon without holes.
SELECT ST_AsText(ST_Buffer(CAST((1, 2) AS Point), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([(1, 2), (8, 2)] AS MultiPoint), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([(0, 0), (10, 0), (10, 10)] AS LineString), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([[(0, 0), (10, 0)], [(0, 5), (10, 5), (10, 9)]] AS MultiLineString), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)], [(3, 3), (3, 7), (7, 7), (7, 3), (3, 3)]] AS Polygon), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([[[(0, 0), (4, 0), (4, 4), (0, 4), (0, 0)]], [[(6, 0), (10, 0), (10, 4), (6, 4), (6, 0)]]] AS MultiPolygon), 0.5, 2), 9);
SELECT ST_AsText(ST_Buffer(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))'), -1), 9);
SELECT ST_AsText(ST_Buffer(readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,3 7,7 7,7 3,3 3))'), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_Buffer(readWKT('LINESTRING(0 0,10 0,10 10)'), 1, 'side=left join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve(CAST([(0, 0), (10, 0), (10, 10)] AS LineString), 1, 'join=mitre'), 9);
SELECT ST_AsText(ST_OffsetCurve(CAST([[(0, 0), (10, 0)], [(0, 5), (10, 5), (10, 9)]] AS MultiLineString), 1), 9);
SELECT ST_AsText(ST_OffsetCurve(readWKT('LINESTRING(0 0,10 0,10 5,5 5,5 -5)'), 1, 'join=mitre'), 9);

-- A ring whose last point is not its first point is closed, and the direction of a ring does not matter.
SELECT ST_AsText(ST_Buffer(CAST([(0, 0), (10, 0), (10, 10), (0, 10)] AS Ring), 1, 2), 9);
SELECT ST_AsText(ST_Buffer(CAST([[(0, 0), (0, 10), (10, 10), (10, 0)]] AS Polygon), -1), 9);

-- The empty geometries of the data types: a `Point` with a NaN coordinate, a line and a polygon without points.
SELECT ST_AsText(ST_Buffer(CAST((nan, 1) AS Point), 1)), ST_AsText(ST_Buffer(CAST([] AS LineString), 1)), ST_AsText(ST_Buffer(CAST([] AS Polygon), 1)), ST_AsText(ST_Buffer(CAST([] AS MultiPolygon), -1, 'side=left'));
SELECT ST_AsText(ST_OffsetCurve(CAST([] AS LineString), 1)), ST_AsText(ST_OffsetCurve(CAST([] AS MultiLineString), 1)), ST_AsText(ST_OffsetCurve(CAST((nan, 1) AS Point), 1)), ST_AsText(ST_OffsetCurve(CAST([] AS Polygon), 1));

-- Arguments that are not constants: the geometry, the distance, the number of segments, the parameters.
SELECT ST_AsText(ST_Buffer(arrayJoin(['POINT(1 2)', 'LINESTRING(1 2,8 2)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))']), 1, 2), 9);
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', number - 1), 9) FROM numbers(3);
SELECT ST_AsText(ST_Buffer(materialize('POINT(1 2)'), 1, number + 1), 9) FROM numbers(3);
SELECT ST_AsText(ST_Buffer(CAST([(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)] AS Ring), 1, ['join=mitre', 'join=bevel'][number % 2 + 1]), 9) FROM numbers(4);
SELECT ST_AsText(ST_Buffer(materialize('LINESTRING(1 2,8 2)'), materialize(1), arrayJoin(['side=left', 'side=right', 'endcap=flat'])), 9);
SELECT ST_AsText(ST_OffsetCurve(materialize('LINESTRING(0 0,10 0,10 10)'), number - 1, 'join=mitre'), 9) FROM numbers(3);
SELECT ST_AsText(ST_OffsetCurve(readWKTLineString('LINESTRING(0 0,10 0,10 10)'), 1, arrayJoin(['join=mitre', 'join=bevel'])), 9);
SELECT ST_AsText(ST_OffsetCurve(arrayJoin(['LINESTRING(0 0,10 0,10 10)', 'LINESTRING(0 0,10 0,10 5,5 5,5 -5)', 'LINESTRING(0 0,10 0,10 10,0 10,0 0)', 'LINESTRING EMPTY']), 1), 9);
SELECT ST_AsText(ST_Buffer(g, 1, 2), 9), ST_AsText(ST_OffsetCurve(g, 1), 9) FROM (SELECT CAST(if(number = 1, NULL, 'LINESTRING(1 2,8 2)') AS Nullable(String)) AS g FROM numbers(3));

-- NULL arguments.
SELECT ST_AsText(ST_Buffer(CAST(NULL AS Nullable(String)), 1)), ST_AsText(ST_Buffer('POINT(1 2)', NULL)), ST_AsText(ST_Buffer('POINT(1 2)', 1, NULL)), ST_AsText(ST_Buffer(NULL, 1, 'quad_segs=2'));
SELECT ST_AsText(ST_OffsetCurve(CAST(NULL AS Nullable(String)), 1)), ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', NULL)), ST_AsText(ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, NULL));

-- The difference from PostGIS: one side of a multi-geometry without a result is an empty polygon
-- (PostGIS returns `GEOMETRYCOLLECTION EMPTY`).
SELECT ST_AsText(ST_Buffer('MULTILINESTRING((0 0,10 0),(0 5,10 5))', 0, 'side=left')), ST_AsText(ST_Buffer('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', -3, 'side=left'));

-- A distance next to the largest number: the buffer is computed while it fits into the numbers. A geometry that is
-- more than 150 orders of magnitude smaller than the distance is a point for it, at every scale, as in PostGIS:
-- the squares of its sizes are lost next to the squares of the distance.
SELECT ST_AsText(ST_Buffer('LINESTRING(0 0,10 0)', 1e308, 'endcap=square'));
SELECT ST_AsText(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1e200, 'join=mitre'));
SELECT ST_NPoints(ST_Buffer('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1e308, 'join=mitre')), ST_NPoints(ST_Buffer('POLYGON((0 0,1e-200 0,1e-200 1e-200,0 1e-200,0 0))', 1, 'join=mitre'));
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(1 1,3 -1)', -1e308)), ST_AsText(ST_OffsetCurve('LINESTRING(1e-200 1e-200,3e-200 -1e-200)', -1));
SELECT ST_AsText(ST_OffsetCurve('LINESTRING(1e308 1e308,-1e308 1e308)', 1e308));

-- Errors: the parameters (PostGIS rejects the same ones), a geometry that is not a line for the offset curve,
-- a distance or a coordinate that is not finite, a result that does not fit into the numbers, the number and the types of the arguments, a text that is not a geometry.
SELECT ST_Buffer('POINT(1 2)', 1, 'bogus=1'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'quad_segs'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'quad_segs='); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'endcap=bogus'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'join=bogus'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'side=bogus'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'QUAD_SEGS=2'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'endcap=ROUND'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'quad_segs= 2'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 0, 'bogus=1'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'bogus=1'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'endcap=square'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'side=left'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=bogus'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'JOIN=MITRE'); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('POINT(1 2)', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('MULTIPOINT((1 2),(3 4))', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('POLYGON((0 0,10 0,10 10,0 10,0 0))', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 0,10 0,10 4,6 4,6 0)))', 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer(materialize('POINT(1 2)'), 1, materialize('bogus=1')); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', nan); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', inf); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1 2)', 1, 'join=mitre mitre_limit=nan'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer(CAST([(0, 0), (inf, 1)] AS LineString), 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', nan); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', -inf); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve(CAST((1, 2) AS Point), 1); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('LINESTRING(-1e308 0,1e308 0)', 1e308, 'endcap=square'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POLYGON((-1e308 -1e308,1e308 -1e308,1e308 1e308,-1e308 1e308,-1e308 -1e308))', 1e308, 'join=mitre'); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer('POINT(1e308 1e308)', 1e308); -- { serverError BAD_ARGUMENTS }
SELECT ST_OffsetCurve('LINESTRING(1e308 1e308,-1e308 1e308)', -1e308); -- { serverError BAD_ARGUMENTS }
SELECT ST_Buffer(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Buffer('POINT(1 2)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Buffer('POINT(1 2)', 1, 2, 3); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 'join=mitre', 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT ST_Buffer(1, 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Buffer('POINT(1 2)', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Buffer('POINT(1 2)', 1, [1]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_OffsetCurve('LINESTRING(0 0,10 0,10 10)', 1, 8); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_Buffer('POINT(1 2', 1); -- { serverError CANNOT_PARSE_TEXT }
