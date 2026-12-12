-- The results do not depend on the unit of the coordinates while the squares of the coordinates are numbers
-- (from about 1e-154 to 1e154): the functions that multiply three or four coordinates (the discriminant of
-- a circle and a line, the square of a cross product, the circle of a triangle, the centroid of an area, the crossing
-- of two segments) move geometries of extreme magnitudes to the usual ones by a power of two and back.

SELECT '-- a vertex that is 1e100 away from the line that replaces it, and the nearest point of a line at the scales of 1e100 and 1e-100';
SELECT asText(simplify('LINESTRING(0 0,0 1e100,1e100 0)', 1e90)), asText(simplify('LINESTRING(0 0,0 1e100,1e100 0)', 1e101));
SELECT lineLocatePointCartesian('LINESTRING(0 0,1e100 0)', 'POINT(5e99 1e80)'), lineLocatePointCartesian('LINESTRING(0 0,1e-100 0,1e-100 1e-100)', 'POINT(9e-101 5e-101)');

SELECT '-- the limit is a half of the length at every scale';
SELECT a, dFullyWithinCartesian(a, b, 1e-40 * unit), dFullyWithinCartesian(a, b, 0.4999 * unit), dFullyWithinCartesian(a, b, 0.5 * unit), dFullyWithinCartesian(a, b, 0.5001 * unit)
FROM values('a String, b String, unit Float64',
    ('MULTIPOINT(0 0,1 0)', 'LINESTRING(0 0,1 0)', 1),
    ('MULTIPOINT(0 0,1e100 0)', 'LINESTRING(0 0,1e100 0)', 1e100),
    ('MULTIPOINT(0 0,1e-100 0)', 'LINESTRING(0 0,1e-100 0)', 1e-100),
    ('MULTIPOINT(0 0,1e150 0)', 'LINESTRING(0 0,1e150 0)', 1e150),
    ('MULTIPOINT(0 0,1e-150 0)', 'LINESTRING(0 0,1e-150 0)', 1e-150));

SELECT '-- two discs around points above the ends of a segment: a gap in the middle (0), no gap (1)';
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52)) AS s
SELECT
    groupArray(dFullyWithinCartesian(
        geometryScale([(0., 0.4472), (1., 0.4472)]::MultiPoint, s, s), geometryScale([(0., 0.), (1., 0.)]::LineString, s, s), 0.6481 * s)),
    groupArray(dFullyWithinCartesian(
        geometryScale([(0., 0.4472), (1., 0.4472)]::MultiPoint, s, s), geometryScale([(0., 0.), (1., 0.)]::LineString, s, s), 0.68 * s))
FROM (SELECT arrayJoin([0, -200, -266, -267, -268, -269, -270, -300, -400, -500, 200, 256, 257, 266, 300, 400, 500]) AS k);

SELECT '-- the number of results that are not the result of the usual scale multiplied by the power of two';
SELECT 'lineLocatePointCartesian', lineLocatePointCartesian(line, point) AS plain,
    arrayCount(k -> lineLocatePointCartesian(
        geometryScale(line, reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52)), reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52))),
        geometryScale(point, reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52)), reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52)))) != plain,
        [266, -266, 400, -400, 500, -500])
FROM (SELECT [(0., 7.), (5., 3.), (9., 8.), (14., 5.)]::LineString AS line, (5., 5.)::Point AS point);

DROP TABLE IF EXISTS scales;
CREATE TABLE scales (k Int32, s Float64 MATERIALIZED reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52))) ENGINE = Memory;
INSERT INTO scales VALUES (266), (-266), (400), (-400), (500), (-500);

SELECT 'simplify 0.5', nPoints(simplify(g, 0.5)), countIf(NOT orderingEquals(simplify(geometryScale(g, s, s), 0.5 * s), geometryScale(simplify(g, 0.5), s, s)))
FROM scales, (SELECT [(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)]::Ring AS g) GROUP BY g;
-- PostGIS, and this function after it, takes a segment whose squared length is less than 2.2e-16 as a point, so with
-- a tolerance that removes points the result depends on the unit below that; the large units are without it.
SELECT 'simplify 3', nPoints(simplify(g, 3)), countIf(NOT orderingEquals(simplify(geometryScale(g, s, s), 3 * s), geometryScale(simplify(g, 3), s, s)))
FROM scales, (SELECT [(0., 0.), (3., 5.), (7., 2.), (11., 9.), (13., 1.)]::LineString AS g) WHERE k > 0 GROUP BY g;

SELECT 'centroidCartesian', centroidCartesian(g) AS plain, countIf(centroidCartesian(geometryScale(g, s, s)) != geometryScale(plain, s, s))
FROM scales, (SELECT [[(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)], [(4., 4.), (6., 4.), (6.5, 6.), (4., 6.5), (4., 4.)]]::Polygon AS g) GROUP BY g;

SELECT 'minimumBoundingRadius', minimumBoundingRadius(g) AS plain,
    countIf(tupleElement(minimumBoundingRadius(geometryScale(g, s, s)), 1) != geometryScale(tupleElement(plain, 1), s, s)
        OR tupleElement(minimumBoundingRadius(geometryScale(g, s, s)), 2) != tupleElement(plain, 2) * s)
FROM scales, (SELECT [(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)]::Ring AS g) GROUP BY g;

SELECT 'minimumBoundingCircle', nPoints(minimumBoundingCircle(g, 4)),
    countIf(NOT orderingEquals(minimumBoundingCircle(geometryScale(g, s, s), 4), geometryScale(minimumBoundingCircle(g, 4), s, s)))
FROM scales, (SELECT [(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)]::Ring AS g) GROUP BY g;

SELECT 'delaunayTriangles', numGeometries(delaunayTriangles(g)), countIf(NOT orderingEquals(delaunayTriangles(geometryScale(g, s, s)), geometryScale(delaunayTriangles(g), s, s)))
FROM scales, (SELECT [(1., 1.), (4., 7.), (8., 3.), (12., 9.), (6., 5.), (10., 2.), (3., 9.), (9., 7.)]::MultiPoint AS g) GROUP BY g;

SELECT 'voronoiPolygons', numGeometries(voronoiPolygons(g)), countIf(NOT orderingEquals(voronoiPolygons(geometryScale(g, s, s)), geometryScale(voronoiPolygons(g), s, s)))
FROM scales, (SELECT [(1., 1.), (4., 7.), (8., 3.), (12., 9.), (6., 5.), (10., 2.), (3., 9.), (9., 7.)]::MultiPoint AS g) GROUP BY g;

SELECT 'voronoiLines', numGeometries(voronoiLines(g)), countIf(NOT orderingEquals(voronoiLines(geometryScale(g, s, s)), geometryScale(voronoiLines(g), s, s)))
FROM scales, (SELECT [(1., 1.), (4., 7.), (8., 3.), (12., 9.), (6., 5.), (10., 2.), (3., 9.), (9., 7.)]::MultiPoint AS g) GROUP BY g;

SELECT 'triangulatePolygon', numGeometries(triangulatePolygon(g)), countIf(NOT orderingEquals(triangulatePolygon(geometryScale(g, s, s)), geometryScale(triangulatePolygon(g), s, s)))
FROM scales, (SELECT [[(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)], [(4., 4.), (6., 4.), (6.5, 6.), (4., 6.5), (4., 4.)]]::Polygon AS g) GROUP BY g;

SELECT 'concaveHull', nPoints(concaveHull(g, 0.5, true)), countIf(NOT orderingEquals(concaveHull(geometryScale(g, s, s), 0.5, true), geometryScale(concaveHull(g, 0.5, true), s, s)))
FROM scales, (SELECT [(1., 1.), (4., 7.), (8., 3.), (12., 9.), (6., 5.), (10., 2.), (3., 9.), (9., 7.)]::MultiPoint AS g) GROUP BY g;

SELECT 'bufferCartesian', nPoints(bufferCartesian(g, 0.5)), countIf(NOT orderingEquals(bufferCartesian(geometryScale(g, s, s), 0.5 * s), geometryScale(bufferCartesian(g, 0.5), s, s)))
FROM scales, (SELECT [(0., 0.), (3., 5.), (7., 2.), (11., 9.), (13., 1.)]::LineString AS g) GROUP BY g;

SELECT 'bufferCartesian mitre', nPoints(bufferCartesian(g, 0.5, 'join=mitre')),
    countIf(NOT orderingEquals(bufferCartesian(geometryScale(g, s, s), 0.5 * s, 'join=mitre'), geometryScale(bufferCartesian(g, 0.5, 'join=mitre'), s, s)))
FROM scales, (SELECT [[(1., 2.), (9., 1.), (12., 6.), (7., 11.), (2., 8.), (1., 2.)], [(4., 4.), (6., 4.), (6.5, 6.), (4., 6.5), (4., 4.)]]::Polygon AS g) GROUP BY g;

SELECT 'offsetCurveCartesian', nPoints(offsetCurveCartesian(g, -0.5)), countIf(NOT orderingEquals(offsetCurveCartesian(geometryScale(g, s, s), -0.5 * s), geometryScale(offsetCurveCartesian(g, -0.5), s, s)))
FROM scales, (SELECT [(0., 0.), (3., 5.), (7., 2.), (11., 9.), (13., 1.)]::LineString AS g) GROUP BY g;

SELECT 'makeValid', asText(makeValid(g, 'method=structure')), countIf(NOT orderingEquals(makeValid(geometryScale(g, s, s), 'method=structure'), geometryScale(makeValid(g, 'method=structure'), s, s)))
FROM scales, (SELECT [[(0., 0.), (6., 6.), (6., 0.), (0., 6.), (0., 0.)]]::Polygon AS g) GROUP BY g;

SELECT 'geometryIsValidDetail', geometryIsValidDetail(g) AS plain,
    countIf(tupleElement(geometryIsValidDetail(geometryScale(g, s, s)), 3) != geometryScale(tupleElement(plain, 3), s, s)
        OR tupleElement(geometryIsValidDetail(geometryScale(g, s, s)), 2) != tupleElement(plain, 2))
FROM scales, (SELECT [[(0., 0.), (6., 6.), (6., 0.), (0., 6.), (0., 0.)]]::Polygon AS g) GROUP BY g;

SELECT 'clusterKMeans', clusterKMeans(g, 2) AS plain, countIf(clusterKMeans(arrayMap(x -> geometryScale(x, s, s), g), 2) != plain)
FROM scales, (SELECT [[[(0., 0.), (4., 0.), (4., 4.), (0., 4.), (0., 0.)]]::Polygon, [[(3., 3.), (7., 3.), (7., 7.), (3., 7.), (3., 3.)]]::Polygon, [[(20., 0.), (24., 1.), (22., 5.), (20., 0.)]]::Polygon] AS g) GROUP BY g;

SELECT '-- coordinates next to the largest number: a result that fits into the numbers, and an error for one that does not';
SELECT minimumBoundingRadius('MULTIPOINT(1.7e308 0,1.7e308 1.7e308)'), minimumBoundingRadius('MULTIPOINT(1.7e308 1.7e308,-1.7e308 -1.7e308)');
SELECT asText(centroidCartesian('POLYGON((1.7e308 1.7e308,1.6e308 1.7e308,1.6e308 1.6e308,1.7e308 1.6e308,1.7e308 1.7e308))'));
SELECT asText(delaunayTriangles('MULTIPOINT(1.7e308 1.7e308,-1.7e308 -1.7e308,1.7e308 -1.7e308)'));
SELECT asText(bufferCartesian('POLYGON((1e308 1e308,-1e308 1e308,-1e308 -1e308,1e308 -1e308,1e308 1e308))', 1e307, 'join=mitre'));
SELECT geometryIsValidDetail('POLYGON((1e308 1e308,-1e308 1e308,1e308 -1e308,-1e308 -1e308,1e308 1e308))');
SELECT minimumBoundingCircle('MULTIPOINT(1.7e308 0,1.7e308 1.7e308)'); -- { serverError BAD_ARGUMENTS }
SELECT minimumBoundingCircle('MULTIPOINT(1.7e308 1.7e308,-1.7e308 -1.7e308)'); -- { serverError BAD_ARGUMENTS }
SELECT voronoiPolygons('MULTIPOINT(1.7e308 1.7e308,-1.7e308 -1.7e308,1.7e308 -1.7e308)'); -- { serverError BAD_ARGUMENTS }
SELECT voronoiLines('MULTIPOINT(1.7e308 1.7e308,-1.7e308 -1.7e308,1.7e308 -1.7e308)'); -- { serverError BAD_ARGUMENTS }
SELECT bufferCartesian('POINT(1e308 1e308)', 1e308); -- { serverError BAD_ARGUMENTS }
SELECT offsetCurveCartesian('LINESTRING(1e308 1e308,-1e308 1e308)', -1e308); -- { serverError BAD_ARGUMENTS }

DROP TABLE scales;
