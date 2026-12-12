-- `ST_DFullyWithin` (`dFullyWithinCartesian`) with a polygon as the second argument: the inside of the polygon is
-- within the distance too, not only its boundary. It is not if the first geometry goes around a place that is farther
-- from it than the distance, and the place is inside the polygon.

SELECT 'a hole of a polygon';
WITH 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 0), ST_DFullyWithin(a, b, 0.5), ST_DFullyWithin(a, b, 0.999), ST_DFullyWithin(a, b, 1), ST_DFullyWithin(a, b, 1.5),
    distanceCartesian(a, 'POINT(2 2)');
-- The second polygon has the same hole, or is beside the hole, or covers a part of it.
WITH 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))' AS a
SELECT ST_DFullyWithin(a, a, 0), ST_DFullyWithin(a, a, 0.5),
    ST_DFullyWithin(a, 'POLYGON((4 4,9 4,9 9,4 9,4 4))', 0), ST_DFullyWithin(a, 'POLYGON((4 4,9 4,9 9,4 9,4 4))', 0.5),
    ST_DFullyWithin(a, 'POLYGON((0 0,2.2 0,2.2 10,0 10,0 0))', 0.5), ST_DFullyWithin(a, 'POLYGON((0 0,1.7 0,1.7 10,0 10,0 0))', 0.5),
    ST_DFullyWithin(a, 'POLYGON((0 0,1.7 0,1.7 10,0 10,0 0))', 0.7);
-- The hole of the second polygon is around the hole of the first one, or is too small for it.
WITH 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))' AS a
SELECT ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(0.5 0.5,3.5 0.5,3.5 3.5,0.5 3.5,0.5 0.5))', 0.25),
    ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1.8 1.8,2.2 1.8,2.2 2.2,1.8 2.2,1.8 1.8))', 0.25),
    ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1.8 1.8,2.2 1.8,2.2 2.2,1.8 2.2,1.8 1.8))', 0.8);

SELECT 'a closed line';
WITH 'LINESTRING(0 0,10 0,10 10,0 10,0 0)' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 0), ST_DFullyWithin(a, b, 1), ST_DFullyWithin(a, b, 4.99), ST_DFullyWithin(a, b, 5), ST_DFullyWithin(a, b, 5.01);
-- The boundary of the polygon is at exactly the distance, and its inside is farther.
SELECT ST_DFullyWithin('LINESTRING(0 0,10 0,10 10,0 10,0 0)', 'POLYGON((1 1,9 1,9 9,1 9,1 1))', 1);
-- A line across the place: two places, each of them is found.
WITH 'MULTILINESTRING((0 0,10 0,10 10,0 10,0 0),(0 5,10 5))' AS a
SELECT ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 2), ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 2.5),
    ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 5,0 5,0 0))', 0), ST_DFullyWithin(a, 'POLYGON((0 3,10 3,10 7,0 7,0 3))', 2),
    ST_DFullyWithin(a, 'POLYGON((0 2.5,10 2.5,10 7.5,0 7.5,0 2.5))', 2.4);
-- Lines that leave a gap: the buffer closes it or not.
WITH 'MULTILINESTRING((0 0,9 0),(10 0,10 9),(10 10,1 10),(0 10,0 1))' AS a, 'POLYGON((1 1,9 1,9 9,1 9,1 1))' AS b
SELECT ST_DFullyWithin(a, b, 1), ST_DFullyWithin(a, b, 3), ST_DFullyWithin(a, b, 5), ST_DFullyWithin(a, b, 5.1);

SELECT 'points around a place';
WITH 'MULTIPOINT(0 0,10 0,10 10,0 10)' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 5), ST_DFullyWithin(a, b, 6), ST_DFullyWithin(a, b, 7.07), ST_DFullyWithin(a, b, 7.08);
WITH 'MULTIPOINT(0 0,10 0,10 10,0 10,5 5)' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 4.9), ST_DFullyWithin(a, b, 5), ST_DFullyWithin(a, b, 6);

SELECT 'polygons around a place';
-- Two polygons with a gap between them, and four polygons that touch in their corners only.
WITH 'MULTIPOLYGON(((0 0,4 0,4 10,0 10,0 0)),((6 0,10 0,10 10,6 10,6 0)))' AS a, 'POLYGON((1 1,9 1,9 9,1 9,1 1))' AS b
SELECT ST_DFullyWithin(a, b, 0.5), ST_DFullyWithin(a, b, 1), ST_DFullyWithin(a, b, 1.01);
WITH 'MULTIPOLYGON(((1 0,2 0,2 1,1 1,1 0)),((2 1,3 1,3 2,2 2,2 1)),((1 2,2 2,2 3,1 3,1 2)),((0 1,1 1,1 2,0 2,0 1)))' AS a, 'POLYGON((1 1,2 1,2 2,1 2,1 1))' AS b
SELECT ST_DFullyWithin(a, b, 0), ST_DFullyWithin(a, b, 0.4), ST_DFullyWithin(a, b, 0.5);
-- A polygon in the hole of another one: the place is a ring between them.
WITH 'MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1)),((4 4,6 4,6 6,4 6,4 4)))' AS a
SELECT ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 1), ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 1.5),
    ST_DFullyWithin(a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 2.2),
    ST_DFullyWithin(a, 'POLYGON((3.5 3.5,6.5 3.5,6.5 6.5,3.5 6.5,3.5 3.5))', 0.5), ST_DFullyWithin(a, 'POLYGON((3.5 3.5,6.5 3.5,6.5 6.5,3.5 6.5,3.5 3.5))', 0.8);

SELECT 'the boundary is near the limit';
-- A corner of the second polygon is nearer than the distance, but outside of the buffer as a polygon
-- (PostGIS answers false here: it tests against that polygon).
WITH 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))' AS a, 'POLYGON((5 5,11.481828 11.343051,5 9,5 5))' AS b
SELECT ST_DFullyWithin(a, b, 2), round(ST_MaxDistance('POINT(10 10)', 'POINT(11.481828 11.343051)'), 4), ST_DFullyWithin(a, b, 1.9998);
-- The same with a place in the middle, which is inside or outside of the second polygon.
WITH 'LINESTRING(0 0,10 0,10 10,0 10,0 0)' AS a
SELECT ST_DFullyWithin(a, 'POLYGON((-4.99 0,14.99 0,14.99 10,-4.99 10,-4.99 0))', 5), ST_DFullyWithin(a, 'POLYGON((-4.99 0,14.99 0,14.99 10,-4.99 10,-4.99 0))', 4.995),
    ST_DFullyWithin(a, 'POLYGON((-4.99 0,4 0,4 10,-4.99 10,-4.99 0))', 4.995);

SELECT 'small and large distances and coordinates';
WITH 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 1e-6), ST_DFullyWithin(a, b, 1e-13), ST_DFullyWithin(a, b, 1e-17), ST_DFullyWithin(a, b, 1e-300),
    ST_DFullyWithin(a, b, 1e10), ST_DFullyWithin(a, b, 1e300), ST_DFullyWithin(a, b, inf);
WITH 'LINESTRING(0 0,10 0,10 10,0 10,0 0)' AS a, 'POLYGON((0 0,10 0,10 10,0 10,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 1e-6), ST_DFullyWithin(a, b, 1e-13), ST_DFullyWithin(a, b, 1e-17), ST_DFullyWithin(a, b, 1e-300),
    ST_DFullyWithin(a, b, 1e10), ST_DFullyWithin(a, b, 1e300), ST_DFullyWithin(a, b, inf);
WITH 'POLYGON((1000000 1000000,1000010 1000000,1000010 1000010,1000000 1000010,1000000 1000000),(1000001 1000001,1000003 1000001,1000003 1000003,1000001 1000003,1000001 1000001))' AS a,
    'POLYGON((1000000 1000000,1000010 1000000,1000010 1000010,1000000 1000010,1000000 1000000))' AS b
SELECT ST_DFullyWithin(a, b, 0), ST_DFullyWithin(a, b, 1e-9), ST_DFullyWithin(a, b, 0.5), ST_DFullyWithin(a, b, 0.999), ST_DFullyWithin(a, b, 1.001);
WITH 'POLYGON((0 0,1e-9 0,1e-9 1e-9,0 1e-9,0 0),(1e-10 1e-10,3e-10 1e-10,3e-10 3e-10,1e-10 3e-10,1e-10 1e-10))' AS a, 'POLYGON((0 0,1e-9 0,1e-9 1e-9,0 1e-9,0 0))' AS b
SELECT ST_DFullyWithin(a, b, 0), ST_DFullyWithin(a, b, 5e-11), ST_DFullyWithin(a, b, 1e-10), ST_DFullyWithin(a, b, 1);

SELECT 'convex first geometries and small second ones need no buffer';
SELECT ST_DFullyWithin('POINT(5 5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 7), ST_DFullyWithin('POINT(5 5)', 'POLYGON((0 0,10 0,10 10,0 10,0 0))', 7.1),
    ST_DFullyWithin('LINESTRING(0 0,10 0)', 'POLYGON((2 -1,8 -1,8 1,2 1,2 -1))', 1), ST_DFullyWithin('LINESTRING(0 0,10 0,10 10)', 'POLYGON((2 -1,11 -1,11 8,9 8,9 1,2 1,2 -1))', 1),
    ST_DFullyWithin('POLYGON((0 0,10 0,5 8,0 0))', 'POLYGON((-1 -1,11 -1,5 9,-1 -1))', 2), ST_DFullyWithin('POLYGON((0 0,10 0,5 8,0 0))', 'POLYGON((-1 -1,11 -1,5 9,-1 -1))', 1),
    ST_DFullyWithin('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))', 5.7), ST_DFullyWithin('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,9 1,9 9,1 9,1 1))', 'POLYGON((4 4,6 4,6 6,4 6,4 4))', 3);

SELECT 'geometries of the native types';
SELECT dFullyWithinCartesian(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))'), readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 0.5),
    dFullyWithinCartesian(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))'), readWKTRing('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 0.5),
    dFullyWithinCartesian(readWKTPolygon('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))'), readWKTRing('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 1),
    dFullyWithinCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10,0 10,0 0)'), readWKTMultiPolygon('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 6,10 6,10 10,6 10,6 6)))'), 4),
    dFullyWithinCartesian(readWKTLineString('LINESTRING(0 0,10 0,10 10,0 10,0 0)'), readWKTMultiPolygon('MULTIPOLYGON(((0 0,4 0,4 4,0 4,0 0)),((6 6,10 6,10 10,6 10,6 6)))'), 3.9),
    dFullyWithinCartesian(readWKT('MULTIPOINT(0 0,10 0,10 10,0 10)'), readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 7), dFullyWithinCartesian(readWKT('MULTIPOINT(0 0,10 0,10 10,0 10)'), readWKT('POLYGON((0 0,10 0,10 10,0 10,0 0))'), 7.1);

SELECT 'a constant first argument, a constant second argument, no constant arguments';
-- The first geometry is kept between the rows (also when the distance changes), or it is another one in every row.
-- The results are put in the order of the arguments: the rows can come in another order.
SELECT arrayMap(x -> x.3, arraySort(groupArray((n, d, r))))
FROM
(
    SELECT t.1 AS n, d, ST_DFullyWithin('POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))', t.2, d) AS r
    FROM (SELECT arrayJoin([(1, 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), (2, 'POLYGON((4 4,9 4,9 9,4 9,4 4))'), (3, 'POLYGON((0 0,3.5 0,3.5 3.5,0 3.5,0 0))'), (4, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(0.5 0.5,3.5 0.5,3.5 3.5,0.5 3.5,0.5 0.5))')]) AS t, arrayJoin([0, 0.5, 1]) AS d)
);
SELECT arrayMap(x -> x.3, arraySort(groupArray((n, d, r))))
FROM
(
    SELECT t.1 AS n, d, ST_DFullyWithin(t.2, 'POLYGON((0 0,10 0,10 10,0 10,0 0))', d) AS r
    FROM (SELECT arrayJoin([(1, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))'), (2, 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), (3, 'LINESTRING(0 0,10 0,10 10,0 10,0 0)'), (4, 'MULTIPOINT(0 0,10 0,10 10,0 10)'), (5, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(4 4,6 4,6 6,4 6,4 4))')]) AS t, arrayJoin([0.5, 1, 5, 7.1]) AS d)
);
SELECT arrayMap(x -> x.3, arraySort(groupArray((n, m, r))))
FROM
(
    SELECT t.1 AS n, u.1 AS m, ST_DFullyWithin(t.2, u.2, 1) AS r
    FROM (SELECT arrayJoin([(1, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,3 1,3 3,1 3,1 1))'), (2, 'POLYGON((0 0,10 0,10 10,0 10,0 0),(1 1,4 1,4 4,1 4,1 1))')]) AS t, arrayJoin([(1, 'POLYGON((0 0,10 0,10 10,0 10,0 0))'), (2, 'POLYGON((5 5,9 5,9 9,5 9,5 5))')]) AS u)
);
-- Many rows: the polygons are squares of the side 2 over a polygon with a hole of the side 2.2 in the middle.
SELECT sum(ST_DFullyWithin('POLYGON((0 0,20 0,20 20,0 20,0 0),(8.9 8.9,11.1 8.9,11.1 11.1,8.9 11.1,8.9 8.9))',
        concat('POLYGON((', toString(x), ' ', toString(y), ',', toString(x + 2), ' ', toString(y), ',', toString(x + 2), ' ', toString(y + 2), ',', toString(x), ' ', toString(y + 2), ',', toString(x), ' ', toString(y), '))'), 0.5)) AS within,
    count() AS all
FROM (SELECT number % 37 / 2 AS x, intDiv(number, 37) / 2 AS y FROM numbers(1369));
