-- A search in a tree of boxes that cannot prune anything visits the whole tree, and a geometry of many parts
-- is a loop over all of them for every point of the other geometry. A loop of such steps is quadratic, so the steps
-- look at the query themselves: these calls would run for minutes, and they end when the time limit of the query
-- is exceeded. (The long loops of other kinds are in the test `06018_postgis_long_call_time_limit`.)

-- A star of 400 thousand points: the boxes of its teeth are one over another around the centre, so a ray from
-- a point of the star goes through most of them, and so does the box of a triangle of the centre and two points.
CREATE TABLE star ENGINE = Memory AS
SELECT [arrayPushBack(arrayMap(i -> ((40 + 20 * (i % 2)) * cos(2 * pi() * i / 400000), (40 + 20 * (i % 2)) * sin(2 * pi() * i / 400000)), range(400000)), (40., 0.))]::Polygon AS polygon;

SELECT ST_IsValid(polygon) FROM star SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
SELECT ST_NPoints(ST_ConcaveHull(polygon, 0.5)) FROM star SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
SELECT ST_NPoints(ST_DelaunayTriangles(polygon)) FROM star SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- All points of a set are equal, so every pair of the points of the two sets is as near as the nearest pair,
-- and the search by the trees of the two sets looks at all of them.
SELECT distanceSpherical(
    arrayMap(i -> (0., 0.), range(200000))::MultiPoint,
    arrayMap(i -> (1., 0.), range(200000))::MultiPoint)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- A hundred thousand lines: every vertex is compared with the box of every line.
SELECT ST_MinimumClearance(arrayMap(i -> [(toFloat64(i), 0.), (toFloat64(i), 1.)], range(100000))::MultiLineString)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

SELECT ST_HausdorffDistance(
    arrayMap(i -> [(toFloat64(i), 0.), (toFloat64(i), 1.)], range(100000))::MultiLineString,
    (SELECT ST_MakeLine(groupArray(ST_Point(number, 5))) FROM numbers(300000)))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- Every point of a multi-point is snapped on its own, and looks at every point of the other geometry
-- to find that it is far.
SELECT ST_NPoints(ST_Snap(
    arrayMap(i -> (toFloat64(i), 0.), range(300000))::MultiPoint,
    arrayMap(i -> (toFloat64(i), 10.), range(300000))::MultiPoint,
    0.5))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- Every point of the blade is compared with the box of every piece that the earlier points have made.
SELECT length(ST_Split(
    (SELECT ST_MakeLine(groupArray(ST_Point(number, 0))) FROM numbers(200000)),
    arrayMap(i -> (toFloat64(i), 0.), range(200000))::MultiPoint))
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- The functions work as before after the calls that were stopped.
SELECT ST_IsValid('POLYGON((0 0,4 0,4 4,0 4,0 0))'), ST_IsValid('POLYGON((0 0,2 2,2 0,0 2,0 0))');
SELECT ST_AsText(ST_ConcaveHull('MULTIPOINT(0 0,4 0,4 4,0 4,2 1)', 0.5));
SELECT ST_AsText(ST_DelaunayTriangles('MULTIPOINT(0 0,4 0,4 4,0 4)'));
SELECT round(distanceSpherical('MULTIPOINT(0 0,0 0)', 'MULTIPOINT(1 0,1 0)'));
SELECT ST_MinimumClearance('MULTILINESTRING((0 0,0 1),(3 0,3 1))');
SELECT ST_HausdorffDistance('MULTILINESTRING((0 0,0 1),(3 0,3 1))', 'LINESTRING(0 5,3 5)');
SELECT ST_AsText(ST_Snap('MULTIPOINT(0 0,5 0)', 'MULTIPOINT(0 10,5 0.1)', 0.5));
SELECT arrayMap(piece -> ST_AsText(piece), ST_Split('LINESTRING(0 0,10 0)', 'MULTIPOINT(2 0,7 0,5 5)'));

DROP TABLE star;
