-- One call of a geometry function can run for a long time, and a query is looked at between its blocks, not inside
-- a call. So the long loops of the functions look at the query themselves: these calls would run for minutes,
-- and they end when the time limit of the query is exceeded.

-- Every point of the second line is compared with every vertex of the first one.
SELECT ST_NPoints(ST_Snap(
    (SELECT ST_MakeLine(groupArray(ST_Point(number, number % 2))) FROM numbers(100000)),
    (SELECT ST_MakeLine(groupArray(ST_Point(number + 0.3, number % 2 + 0.2))) FROM numbers(100000)),
    0.5))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- The ring is a zigzag of 100 thousand points whose last segment crosses all of it: the union of its pieces
-- searches through the teeth for every edge.
SELECT ST_NPoints(ST_MakeValid(ST_MakePolygon(ST_AddPoint(
    (SELECT ST_MakeLine(groupArray(ST_Point(number, number % 2))) FROM numbers(100000)),
    ST_Point(0, 0)))))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- Every point is compared with every centre in every iteration.
SELECT length(ST_ClusterKMeans(
    arrayMap(i -> ST_Point(cityHash64(i) % 1000000 / 7, cityHash64(i, 1) % 1000000 / 7), range(200000)),
    1000))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- The functions work as before after the calls that were stopped.
SELECT ST_AsText(ST_Snap('LINESTRING(0 0,10 0)', 'POINT(5 0.1)', 0.5));
SELECT ST_AsText(ST_MakeValid('POLYGON((0 0,2 2,2 0,0 2,0 0))'));
SELECT ST_ClusterKMeans(['POINT(0 0)', 'POINT(1 1)', 'POINT(10 10)', 'POINT(11 11)'], 2);
