-- The functions of the plane multiply coordinates by each other, and the squares of coordinates above about 1e154
-- are not numbers, and below 1e-154 they are zeros. A row whose largest coordinate is not between 2^-100 and 2^451
-- is computed in another unit: its geometries and lengths are multiplied by a power of two, which changes no digit,
-- and the result is multiplied back. So a result does not depend on the unit over the whole range of Float64.

SELECT '-- a line that crosses a box next to the largest number';
SELECT asText(clipByBox2D('LINESTRING(-1 -1e308,1 1e308)', -0.5, -1.0, 0.5, 1.0));
SELECT asText(clipByBox2D('LINESTRING(-1e308 -1e308,1e308 1e308)', -5e307, -5e307, 5e307, 2.5e307));

SELECT '-- the middle of a line of the length 2e200';
SELECT asText(lineInterpolatePointCartesian('LINESTRING(-1e200 0,1e200 0)', 0.5)),
    asText(lineSubstringCartesian('LINESTRING(-1e200 0,1e200 0)', 0.25, 0.75)),
    asText(lineInterpolatePointsCartesian('LINESTRING(-1e200 0,1e200 0)', 0.25)),
    lineLocatePointCartesian('LINESTRING(-1e200 0,1e200 0)', 'POINT(5e199 1e199)');

SELECT '-- the distance to a line of the length 2.8e200';
SELECT distanceCartesian('POINT(0 1e200)', 'LINESTRING(-1e200 -1e200,1e200 1e200)'),
    asText(closestPointCartesian('LINESTRING(-1e200 -1e200,1e200 1e200)', 'POINT(0 1e200)')),
    asText(shortestLineCartesian('POINT(0 1e200)', 'LINESTRING(-1e200 -1e200,1e200 1e200)'));
-- The numbers next to 1e200 are 1e184 apart, so a point that is 1 away from the line is on it, as it is in PostGIS.
SELECT distanceCartesian('POINT(0 1)', 'LINESTRING(-1e200 -1e200,1e200 1e200)'),
    asText(closestPointCartesian('LINESTRING(-1e200 -1e200,1e200 1e200)', 'POINT(0 1)'));

SELECT '-- the measures in the units of 2^700, 2^-700 and 2^500: an area that does not fit is infinite';
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52)) AS s
SELECT k, lengthCartesian(geometryScale([(0., 0.), (3., 4.)]::LineString, s, s)) / s,
    perimeterCartesian(geometryScale([[(0., 0.), (4., 0.), (4., 3.), (0., 0.)]]::Polygon, s, s)) / s,
    areaCartesian(geometryScale([[(0., 0.), (4., 0.), (4., 3.), (0., 0.)]]::Polygon, s, s)) / s / s
FROM (SELECT arrayJoin([700, -700, 500]) AS k);

SELECT '-- a circle whose center is of another magnitude than the point';
SELECT pointInsideCircle('POINT(0 0)', 1e200, 0, 5e199), pointInsideCircle('POINT(0 0)', 1e200, 0, 2e200),
    pointInsideCircle('POINT(1e-200 0)', 0, 0, 2e-200), pointInsideCircle('POINT(3e-200 0)', 0, 0, 2e-200),
    pointInsideCircle('POINT(1e200 1e200)', 1e200 + 1e190, 1e200, 2e190), pointInsideCircle('POINT(1e200 1e200)', 1e200 + 1e190, 1e200, 5e189);

SELECT '-- a constant polygon and the points of the rows, of one unit and of different ones';
SELECT sum(containsCartesian('POLYGON((0 0,4e200 0,4e200 4e200,0 4e200,0 0))', (number * 1e200, 2e200)::Point)),
    sum(intersectsCartesian('POLYGON((0 0,4e200 0,4e200 4e200,0 4e200,0 0))', (number * 1e200, 2e200)::Point)),
    sum(dWithinCartesian('POLYGON((0 0,4e-200 0,4e-200 4e-200,0 4e-200,0 0))', (number * 1e-200, 2e-200)::Point, 1.5e-200))
FROM numbers(10);
SELECT groupArray(containsCartesian(geometryScale([[(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]]::Polygon, u, u), (number * u, 2 * u)::Point)),
    groupArray(distanceCartesian(geometryScale([(0., 0.), (4., 3.)]::LineString, u, u), (4 * u, 0)::Point) / u)
FROM (SELECT number, reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + [0, 600, -600, 1000, -1000][number % 5 + 1]), 52)) AS u FROM numbers(10));

SELECT '-- the number of results that are not the result of the usual scale multiplied by the power of two';

DROP TABLE IF EXISTS scales;
CREATE TABLE scales (k Int32, s Float64 MATERIALIZED reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52))) ENGINE = Memory;
INSERT INTO scales VALUES (451), (-101), (-451), (600), (-600), (1000), (-1000);

DROP TABLE IF EXISTS shapes;
CREATE TABLE shapes (id UInt8, g String) ENGINE = Memory;
INSERT INTO shapes VALUES
    (1, 'POINT(5 5)'),
    (2, 'MULTIPOINT(1 1,4 7,8 3,12 9,6 5,10 2,3 9,9 7)'),
    (3, 'LINESTRING(0 0,3 5,7 2,11 9,13 1)'),
    (4, 'MULTILINESTRING((0 0,3 5,7 2),(7 2,11 9,13 1),(2 9,10 0.5))'),
    (5, 'POLYGON((1 2,9 1,12 6,7 11,2 8,1 2),(4 4,6 4,6.5 6,4 6.5,4 4))'),
    (6, 'MULTIPOLYGON(((1 2,9 1,12 6,7 11,2 8,1 2)),((14 1,18 2,17 6,13 5,14 1)))'),
    (7, 'POLYGON((6 3,15 4,14 10,8 9,6 3))'),
    (8, 'LINESTRING(0 7,5 3,9 8,14 5)'),
    (9, 'POINT(3 3)');

-- The geometries of a row in the other unit.
DROP VIEW IF EXISTS pairs;
CREATE VIEW pairs AS
    SELECT s, a.g AS a, b.g AS b, geometryScale(a.g, s, s) AS a_scaled, geometryScale(b.g, s, s) AS b_scaled
    FROM scales, shapes AS a, shapes AS b;

DROP VIEW IF EXISTS ones;
CREATE VIEW ones AS SELECT s, id, g, geometryScale(g, s, s) AS g_scaled FROM scales, shapes;

SELECT 'the predicates', count(), countIf(
    (intersectsCartesian(a_scaled, b_scaled), disjointCartesian(a_scaled, b_scaled), containsCartesian(a_scaled, b_scaled),
     containsProperlyCartesian(a_scaled, b_scaled), withinCartesian(a_scaled, b_scaled), coversCartesian(a_scaled, b_scaled),
     coveredByCartesian(a_scaled, b_scaled), touchesCartesian(a_scaled, b_scaled), crossesCartesian(a_scaled, b_scaled),
     overlapsCartesian(a_scaled, b_scaled), equalsCartesian(a_scaled, b_scaled), relateCartesian(a_scaled, b_scaled))
    != (intersectsCartesian(a, b), disjointCartesian(a, b), containsCartesian(a, b), containsProperlyCartesian(a, b), withinCartesian(a, b),
        coversCartesian(a, b), coveredByCartesian(a, b), touchesCartesian(a, b), crossesCartesian(a, b), overlapsCartesian(a, b),
        equalsCartesian(a, b), relateCartesian(a, b)))
FROM pairs;

SELECT 'the distances', count(), countIf(
    (distanceCartesian(a_scaled, b_scaled), maxDistanceCartesian(a_scaled, b_scaled), hausdorffDistanceCartesian(a_scaled, b_scaled),
     hausdorffDistanceCartesian(a_scaled, b_scaled, 0.5), frechetDistanceCartesian(a_scaled, b_scaled))
    != (distanceCartesian(a, b) * s, maxDistanceCartesian(a, b) * s, hausdorffDistanceCartesian(a, b) * s,
        hausdorffDistanceCartesian(a, b, 0.5) * s, frechetDistanceCartesian(a, b) * s))
FROM pairs;

SELECT 'the limits of a distance', count(), countIf(
    (dWithinCartesian(a_scaled, b_scaled, 0.5 * s), dWithinCartesian(a_scaled, b_scaled, 6 * s), dWithinCartesian(a_scaled, b_scaled, 40 * s),
     dFullyWithinCartesian(a_scaled, b_scaled, 0.5 * s), dFullyWithinCartesian(a_scaled, b_scaled, 6 * s), dFullyWithinCartesian(a_scaled, b_scaled, 40 * s))
    != (dWithinCartesian(a, b, 0.5), dWithinCartesian(a, b, 6), dWithinCartesian(a, b, 40),
        dFullyWithinCartesian(a, b, 0.5), dFullyWithinCartesian(a, b, 6), dFullyWithinCartesian(a, b, 40)))
FROM pairs;

SELECT 'the nearest and the farthest points', count(), countIf(
    (ifNull(asText(closestPointCartesian(a_scaled, b_scaled)), ''), ifNull(asText(shortestLineCartesian(a_scaled, b_scaled)), ''),
     ifNull(asText(longestLineCartesian(a_scaled, b_scaled)), ''))
    != (ifNull(asText(geometryScale(closestPointCartesian(a, b), s, s)), ''), ifNull(asText(geometryScale(shortestLineCartesian(a, b), s, s)), ''),
        ifNull(asText(geometryScale(longestLineCartesian(a, b), s, s)), '')))
FROM pairs;

SELECT 'geometrySnap, clipByBox2D', count(), countIf(
    (ifNull(asText(geometrySnap(a_scaled, b_scaled, 0.5 * s)), ''), ifNull(asText(geometrySnap(a_scaled, b_scaled, 2 * s)), ''),
     ifNull(asText(clipByBox2D(a_scaled, b_scaled)), ''), ifNull(asText(clipByBox2D(a_scaled, 2 * s, 1.5 * s, 10 * s, 8 * s)), ''))
    != (ifNull(asText(geometryScale(geometrySnap(a, b, 0.5), s, s)), ''), ifNull(asText(geometryScale(geometrySnap(a, b, 2), s, s)), ''),
        ifNull(asText(geometryScale(clipByBox2D(a, b), s, s)), ''), ifNull(asText(geometryScale(clipByBox2D(a, 2, 1.5, 10, 8), s, s)), '')))
FROM pairs;

SELECT 'the points of a geometry', count(), countIf(
    (ifNull(asText(centroidCartesian(g_scaled)), ''), ifNull(asText(pointOnSurface(g_scaled)), ''), ifNull(asText(convexHullCartesian(g_scaled)), ''),
     ifNull(asText(orientedEnvelope(g_scaled)), ''), ifNull(asText(minimumClearanceLine(g_scaled)), ''),
     ifNull(asText(minimumBoundingCircle(g_scaled, 4)), ''), ifNull(asText(geometryNormalize(g_scaled)), ''))
    != (ifNull(asText(geometryScale(centroidCartesian(g), s, s)), ''), ifNull(asText(geometryScale(pointOnSurface(g), s, s)), ''),
        ifNull(asText(geometryScale(convexHullCartesian(g), s, s)), ''), ifNull(asText(geometryScale(orientedEnvelope(g), s, s)), ''),
        ifNull(asText(geometryScale(minimumClearanceLine(g), s, s)), ''), ifNull(asText(geometryScale(minimumBoundingCircle(g, 4), s, s)), ''),
        ifNull(asText(geometryScale(geometryNormalize(g), s, s)), '')))
FROM ones;

SELECT 'the editors', count(), countIf(
    (ifNull(asText(removeRepeatedPoints(g_scaled, 4.5 * s)), ''), ifNull(asText(segmentizeCartesian(g_scaled, 1.5 * s)), ''),
     ifNull(asText(simplifyPreserveTopology(g_scaled, 3 * s)), ''), ifNull(asText(forcePolygonCW(g_scaled)), ''),
     ifNull(asText(forcePolygonCCW(g_scaled)), ''), ifNull(asText(forceRHR(g_scaled)), ''))
    != (ifNull(asText(geometryScale(removeRepeatedPoints(g, 4.5), s, s)), ''), ifNull(asText(geometryScale(segmentizeCartesian(g, 1.5), s, s)), ''),
        ifNull(asText(geometryScale(simplifyPreserveTopology(g, 3), s, s)), ''), ifNull(asText(geometryScale(forcePolygonCW(g), s, s)), ''),
        ifNull(asText(geometryScale(forcePolygonCCW(g), s, s)), ''), ifNull(asText(geometryScale(forceRHR(g), s, s)), '')))
FROM ones;

SELECT 'concaveHull', count(), countIf(
    (ifNull(asText(concaveHull(g_scaled, 0.3)), ''), ifNull(asText(concaveHull(g_scaled, 0.5, true)), ''))
    != (ifNull(asText(geometryScale(concaveHull(g, 0.3), s, s)), ''), ifNull(asText(geometryScale(concaveHull(g, 0.5, true), s, s)), '')))
FROM ones;

SELECT 'simplifyPolygonHull', count(), countIf(
    (ifNull(asText(simplifyPolygonHull(g_scaled, 0.5)), ''), ifNull(asText(simplifyPolygonHull(g_scaled, 0.5, false)), ''))
    != (ifNull(asText(geometryScale(simplifyPolygonHull(g, 0.5), s, s)), ''), ifNull(asText(geometryScale(simplifyPolygonHull(g, 0.5, false), s, s)), '')))
FROM ones WHERE id IN (5, 6, 7);

SELECT 'the numbers of a geometry', count(), countIf(
    (lengthCartesian(g_scaled), perimeterCartesian(g_scaled), areaCartesian(g_scaled), minimumClearance(g_scaled),
     tupleElement(minimumBoundingRadius(g_scaled), 2), geometryIsSimple(g_scaled), isPolygonCW(g_scaled), isPolygonCCW(g_scaled))
    != (lengthCartesian(g) * s, perimeterCartesian(g) * s, areaCartesian(g) * s * s, minimumClearance(g) * s,
        tupleElement(minimumBoundingRadius(g), 2) * s, geometryIsSimple(g), isPolygonCW(g), isPolygonCCW(g)))
FROM ones;

SELECT 'the points along a line', count(), countIf(
    (ifNull(asText(lineInterpolatePointCartesian(g_scaled, 0.3)), ''), ifNull(asText(lineInterpolatePointsCartesian(g_scaled, 0.3)), ''),
     ifNull(asText(lineSubstringCartesian(g_scaled, 0.1, 0.9)), ''), ifNull(asText(lineExtend(g_scaled, s, 2 * s)), ''),
     lineLocatePointCartesian(g_scaled, (5 * s, 5 * s)::Point), geometryIsRing(g_scaled))
    != (ifNull(asText(geometryScale(lineInterpolatePointCartesian(g, 0.3), s, s)), ''), ifNull(asText(geometryScale(lineInterpolatePointsCartesian(g, 0.3), s, s)), ''),
        ifNull(asText(geometryScale(lineSubstringCartesian(g, 0.1, 0.9), s, s)), ''), ifNull(asText(geometryScale(lineExtend(g, 1, 2), s, s)), ''),
        lineLocatePointCartesian(g, (5., 5.)::Point), geometryIsRing(g)))
FROM ones WHERE id IN (3, 8);

SELECT 'the angles', count(), countIf(
    (azimuthCartesian(a_scaled, b_scaled), angleCartesian(a_scaled, b_scaled, (s, 9 * s)::Point))
    != (azimuthCartesian(a, b), angleCartesian(a, b, (1., 9.)::Point)))
FROM pairs WHERE a IN ('POINT(5 5)', 'POINT(3 3)') AND b IN ('POINT(5 5)', 'POINT(3 3)');

SELECT 'the clusters', count(), countIf(
    (clusterDBSCAN(scaled, 1.5 * s, 2), clusterDBSCAN(scaled, 15 * s, 1), clusterWithin(scaled, 1.5 * s), clusterWithin(scaled, 15 * s),
     clusterKMeans(scaled, 2), clusterKMeans(scaled, 2, 3 * s), clusterIntersecting(scaled))
    != (clusterDBSCAN(plain, 1.5, 2), clusterDBSCAN(plain, 15, 1), clusterWithin(plain, 1.5), clusterWithin(plain, 15),
        clusterKMeans(plain, 2), clusterKMeans(plain, 2, 3), clusterIntersecting(plain)))
FROM (SELECT s, arraySort(groupArray(g)) AS plain, arrayMap(x -> geometryScale(x, s, s), plain) AS scaled FROM ones GROUP BY s);

SELECT 'generatePoints', count(), countIf(
    ifNull(asText(generatePoints(g_scaled, 20, 5)), '') != ifNull(asText(geometryScale(generatePoints(g, 20, 5), s, s)), ''))
FROM ones WHERE id IN (5, 6, 7);

-- The cuts of `subdivide` are not closer than 1e-12 to the sides of a box, as in PostGIS, so the small units differ.
SELECT 'subdivide', count(), countIf(
    arrayMap(x -> asText(x), subdivide(g_scaled, 5)) != arrayMap(x -> asText(geometryScale(x, s, s)), subdivide(g, 5)))
FROM ones WHERE s > 1;

DROP VIEW ones;
DROP VIEW pairs;
DROP TABLE shapes;
DROP TABLE scales;

SELECT '-- a line that is extended by a distance of another magnitude';
SELECT asText(lineExtend('LINESTRING(0 0,1e-300 0)', 1e10)), asText(lineExtend('LINESTRING(0 0,3e-200 4e-200)', 5, 10)),
    asText(lineExtend('LINESTRING(0 0,3e300 4e300)', 5e300, 1e301)), asText(lineExtend('LINESTRING(1e300 1e300,3 4)', 5)),
    asText(lineExtend('LINESTRING(0 0,3e-20 4e-20)', 5e300)), asText(lineExtend('LINESTRING(-1.7e308 0,1.7e308 0)', 1e306)),
    asText(lineExtend('LINESTRING(0 0,-1e308 -1e308)', 1e308)), asText(lineExtend('LINESTRING(0 0,1.5e-323 2e-323)', 2.5e-323));

SELECT '-- a geometry and a distance of different magnitudes';
SELECT dWithinCartesian('POINT(0 0)', 'POINT(1e-300 0)', 1), dWithinCartesian('POINT(0 0)', 'POINT(1e-300 0)', 1e100),
    dWithinCartesian('POINT(0 0)', 'POINT(1e300 0)', 1), dFullyWithinCartesian('POINT(0 0)', 'POINT(1e-300 0)', 1e100),
    asText(segmentizeCartesian('LINESTRING(0 0,1e-300 0)', 1e10)), asText(removeRepeatedPoints('LINESTRING(0 0,1e-300 0,2e-300 0,5e-300 0)', 1e10)),
    asText(removeRepeatedPoints('LINESTRING(0 0,1e300 0,2e300 0,5e300 0)', 1));
SELECT asText(clipByBox2D('LINESTRING(0 0,1e-300 1e-300)', -1e10, -1e10, 1e10, 1e10)), asText(clipByBox2D('LINESTRING(0 0,1e-300 1e-300)', 1e10, 1e10, 2e10, 2e10)),
    asText(clipByBox2D('LINESTRING(0 0,1e-300 1e-300)', 5e-301, -1e10, 1e10, 1e10)), asText(clipByBox2D('LINESTRING(-1 -1,1 1)', 0, -1e308, 1e308, 1e308));
SELECT clusterDBSCAN(['POINT(0 0)', 'POINT(1e-300 0)', 'POINT(5e-300 0)'], 1e10, 1), clusterDBSCAN(['POINT(0 0)', 'POINT(1e-300 0)', 'POINT(5e-300 0)'], 2e-300, 1),
    clusterWithin(['POINT(0 0)', 'POINT(1e-300 0)', 'POINT(5e-300 0)'], 1e10), clusterWithin(['POINT(0 0)', 'POINT(1e-300 0)', 'POINT(5e-300 0)'], 2e-300);

SELECT '-- a result that reaches further than the numbers do';
SELECT lineExtend('LINESTRING(0 0,1 0)', inf); -- { serverError BAD_ARGUMENTS }
SELECT lineExtend('LINESTRING(0 0,1e308 0)', 1e308); -- { serverError BAD_ARGUMENTS }
SELECT distanceCartesian('POINT(-1e308 0)', 'POINT(1e308 0)'), maxDistanceCartesian('POINT(-1e308 0)', 'POINT(1e308 0)'),
    asText(centroidCartesian('MULTIPOINT(1e308 1e308,1e308 -1e308,-1e308 1e308,1e308 1e308)'));
