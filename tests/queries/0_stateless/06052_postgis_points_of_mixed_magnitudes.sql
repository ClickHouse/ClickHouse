-- Points with coordinates of very different magnitudes in one call. A function that multiplies coordinates calculates
-- a call with a coordinate of 1e308 in another unit, where a coordinate of 1e-170 is zero. What only compares
-- the coordinates of points with each other, or returns points as they are, takes the coordinates as they are:
-- https://github.com/ClickHouse/ClickHouse/pull/136907#discussion_r4806851584

SELECT 'Two different points are not equal and do not intersect';
WITH (1e-170, 1e308)::Point AS a, (0., 1e308)::Point AS b
SELECT a = b, orderingEquals(a, b), intersectsCartesian(a, b), equalsCartesian(a, b), clusterIntersecting([a, b]);
WITH (1e-170, 1e308)::Point AS a, (0., 1e308)::Point AS b
SELECT disjointCartesian(a, b), containsCartesian(a, b), containsProperlyCartesian(a, b), withinCartesian(a, b), coversCartesian(a, b),
    coveredByCartesian(a, b), touchesCartesian(a, b), crossesCartesian(a, b), overlapsCartesian(a, b), relateCartesian(a, b), relateCartesian(a, a);
WITH (1e308, 1e-170)::Point AS a, (1e308, 0.)::Point AS b, (1e308, -1e-170)::Point AS c
SELECT intersectsCartesian(a, b), intersectsCartesian(b, c), equalsCartesian(a, c), intersectsCartesian(a, a), equalsCartesian(c, c);

SELECT 'Every row of a column, with a constant and without it';
SELECT x, intersectsCartesian((x, 1e308)::Point, (0., 1e308)::Point), equalsCartesian((0., 1e308)::Point, (x, 1e308)::Point),
    intersectsCartesian((x, y)::Point, (-x, y)::Point), relateCartesian((x, y)::Point, (0., y)::Point)
FROM (SELECT arrayJoin([0., 1e-170, -1e-170, 1e-300, 5e-324, 1.]) AS x, materialize(1e308) AS y);

-- A constant set of points, which is prepared for the block, and the points of a table.
WITH arrayMap(i -> (i * 1e-170, 1e308), range(200))::MultiPoint AS points
SELECT sum(intersectsCartesian(points, (number * 1e-170, 1e308)::Point)), sum(intersectsCartesian(points, (number * 1e-170 + 5e-171, 1e308)::Point)),
    sum(containsCartesian(points, (number * 5e-171, 1e308)::Point)), sum(intersectsCartesian((number * 5e-171, 1e308)::Point, points)),
    sum(disjointCartesian(points, (number * 5e-171, 1e308)::Point)),
    sum(equalsCartesian(arrayMap(i -> ((i + number % 2) * 1e-170, 1e308), range(200))::MultiPoint, points)),
    sum(overlapsCartesian(arrayMap(i -> ((i + number) * 1e-170, 1e308), range(200))::MultiPoint, points))
FROM numbers(400);
SELECT count(), sum(intersectsCartesian(a, b)), sum(equalsCartesian(a, b)), sum(a = b)
FROM (SELECT (number % 7 * 1e-170, 1e308)::Point AS a, (number % 5 * 1e-170, 1e308)::Point AS b FROM numbers(3500));

SELECT 'Sets of points';
WITH [(1e-170, 1e308), (5., 5.)]::MultiPoint AS a, [(0., 1e308), (5., 5.)]::MultiPoint AS b, [(5., 5.), (1e-170, 1e308)]::MultiPoint AS c
SELECT equalsCartesian(a, b), equalsCartesian(a, c), intersectsCartesian(a, b), overlapsCartesian(a, b), overlapsCartesian(a, c),
    containsCartesian(a, (1e-170, 1e308)::Point), containsCartesian(b, (1e-170, 1e308)::Point), relateCartesian(a, b), relateCartesian(a, c);
SELECT geometryIsSimple([(1e-170, 1e308), (0., 1e308)]::MultiPoint), geometryIsSimple([(1e-170, 1e308), (0., 1e308), (1e-170, 1e308)]::MultiPoint);

SELECT 'No other geometry of the array changes whether two geometries intersect';
SELECT clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)']), clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)', 'POINT(0 1e308)']);
SELECT clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)', 'LINESTRING(5 1e308,6 1e308)']),
    clusterIntersecting(['POINT(0 0)', 'POINT(1e-170 0)', 'POLYGON((1e300 1e300,3e300 1e300,3e300 3e300,1e300 3e300,1e300 1e300))', 'POINT(1e-170 0)']);
-- A small polygon with a point in it and a point outside of it, next to a large polygon with a point in it.
SELECT clusterIntersecting(['POLYGON((1e-170 1e-170,3e-170 1e-170,3e-170 3e-170,1e-170 3e-170,1e-170 1e-170))', 'POINT(2e-170 2e-170)', 'POINT(5e-170 5e-170)',
    'POLYGON((1e300 1e300,3e300 1e300,3e300 3e300,1e300 3e300,1e300 1e300))', 'POINT(2e300 2e300)', 'LINESTRING(0 2e-170,9e-170 2e-170)']);
SELECT clusterIntersecting(['LINESTRING(0 0,1e200 1e200)', 'LINESTRING(0 1e200,1e200 0)', 'POINT(5e199 5e199)', 'POINT(1e-100 1e200)', 'POINT(0 1e200)']);
-- Small lines whose coordinates are powers of two: they are numbers in the unit of a point of 2^1000, but their products
-- are not. Every two geometries are compared in the unit of the two of them, as `intersectsCartesian` compares them.
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 500), 52)) AS t, reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + 1000), 52)) AS large,
    [(0., 0.), (4 * t, 4 * t)]::LineString::Geometry AS line, [(2 * t, 0.), (4 * t, t)]::LineString::Geometry AS apart,
    [(0., 4 * t), (4 * t, 0.)]::LineString::Geometry AS crossing, [(large, 0.), (large, large)]::LineString::Geometry AS large_line
SELECT intersectsCartesian(line, apart), intersectsCartesian(line, crossing), intersectsCartesian(apart, crossing),
    clusterIntersecting([line, apart]), clusterIntersecting([line, apart, (large, 0.)::Point::Geometry]),
    clusterIntersecting([line, crossing, (large, 0.)::Point::Geometry]), clusterIntersecting([line, apart, large_line]),
    clusterIntersecting([line, large_line, apart, crossing]);
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 500), 52)) AS t, reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + 1000), 52)) AS large,
    [[(0., 0.), (4 * t, 0.), (4 * t, 4 * t), (0., 0.)]]::Polygon::Geometry AS polygon, (t, 2 * t)::Point::Geometry AS outside, (3 * t, t)::Point::Geometry AS inside
SELECT intersectsCartesian(polygon, outside), intersectsCartesian(polygon, inside), clusterIntersecting([polygon, outside, inside]),
    clusterIntersecting([polygon, outside, inside, (large, 0.)::Point::Geometry]);
-- The same next to geometries of the usual magnitudes, where the products of smaller coordinates are not numbers.
WITH reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 600), 52)) AS t,
    [(0., 0.), (4 * t, 4 * t)]::LineString::Geometry AS line, [(2 * t, 0.), (4 * t, t)]::LineString::Geometry AS apart,
    [(0., 4 * t), (4 * t, 0.)]::LineString::Geometry AS crossing
SELECT intersectsCartesian(line, apart), intersectsCartesian(line, crossing), clusterIntersecting([line, apart]),
    clusterIntersecting([line, apart, (1., 1.)::Point::Geometry]), clusterIntersecting([line, crossing, (1., 1.)::Point::Geometry]),
    clusterIntersecting([line, apart, [(1., 1.), (2., 2.)]::LineString::Geometry, [(1., 2.), (2., 1.)]::LineString::Geometry, (1.5, 1.5)::Point::Geometry]);

SELECT 'The union, the intersection and the differences of sets of points';
WITH [(1e-170, 1e308), (5., 5.)]::MultiPoint AS a, [(0., 1e308), (5., 5.)]::MultiPoint AS b
SELECT asText(unionCartesian(a, b)), asText(intersectionCartesian(a, b)), asText(differenceCartesian(a, b)), asText(symDifferenceCartesian(a, b));
SELECT asText(unaryUnionCartesian([(1e-170, 1e308), (0., 1e308), (1e-170, 1e308)]::MultiPoint)),
    asText(unionCartesian([(1e-170, 1e308)::Point, (0., 1e308)::Point, (1e-170, 1e308)::Point]));

SELECT 'The points that are not repeated';
SELECT asText(removeRepeatedPoints((1e-170, 1e308)::Point)), asText(removeRepeatedPoints([(1e-170, 1e308), (0., 1e308), (1e-170, 1e308)]::MultiPoint)),
    asText(removeRepeatedPoints([(1e-170, 1e308), (0., 1e308)]::MultiPoint)), asText(removeRepeatedPoints([(3., 3.), (1e-170, 1e308), (0., 1e308), (0., 1e308), (5., 5.)]::LineString)),
    asText(removeRepeatedPoints('POLYGON((0 0,1e-170 0,1e-170 0,1e308 0,1e308 1e308,0 1e308,0 0))'));
-- Only equal points are repeated ones. PostGIS removes a point of a multi-point that is closer than 1e-162 to another one.
SELECT asText(removeRepeatedPoints('MULTIPOINT((1e-170 1),(0 1))')), asText(removeRepeatedPoints('MULTIPOINT((1e-200 0),(2e-200 0),(1e-200 0))')),
    asText(removeRepeatedPoints('MULTIPOINT((1e-170 1),(0 1),(0 1))', 0)), asText(removeRepeatedPoints('MULTIPOINT((0 0),(-0 0),(0 -0))'));
-- A zero, a negative number and NaN are not a tolerance.
SELECT asText(removeRepeatedPoints('LINESTRING(3 3,1e-170 1e308,0 1e308,0 1e308,5 5)', 0)), asText(removeRepeatedPoints('LINESTRING(3 3,1e-170 1e308,0 1e308,0 1e308,5 5)', -1)),
    asText(removeRepeatedPoints('LINESTRING(3 3,1e-170 1e308,0 1e308,0 1e308,5 5)', nan)), asText(removeRepeatedPoints('MULTIPOINT((1e-170 1e308),(0 1e308),(0 1e308))', -1));
SELECT x, asText(removeRepeatedPoints([(x, 1e308), (0., 1e308), (x, 1e308)]::MultiPoint)), asText(removeRepeatedPoints([(x, 1e308), (0., 1e308), (x, 1e308)]::MultiPoint, tolerance))
FROM (SELECT arrayJoin([0., 1e-170, 1.]) AS x, materialize(0.) AS tolerance);

SELECT 'Points are returned as they are';
WITH [(1e-170, 1e308), (0., 1e308), (5., 5.)]::MultiPoint AS points, (1e-170, 1e308)::Point AS point
SELECT asText(geometryNormalize(points)), asText(makeValid(points)), asText(makeValid(points, 'method=structure')), asText(makeValid(point, 'method=structure')),
    asText(segmentizeCartesian(points, 1)), asText(segmentizeCartesian(point, 1)), asText(simplifyVW(points, 1)), asText(simplifyPreserveTopology(points, 1)),
    asText(forcePolygonCW(points)), asText(forcePolygonCCW(point)), asText(forceRHR(points));
SELECT asText(forcePolygonCW('LINESTRING(1e-170 1e308,0 1e308,5 5)')), asText(forcePolygonCCW('LINESTRING(1e-170 1e308,0 1e308,5 5)')), asText(forceRHR('LINESTRING(1e-170 1e308,0 1e308,5 5)'));
SELECT arrayMap(piece -> asText(piece), subdivide((1e-170, 1e308)::Point, 5)), arrayMap(piece -> asText(piece), subdivide([(1e-170, 1e308), (0., 1e308), (1e-170, 1e308)]::MultiPoint, 5));
SELECT arrayMap(piece -> asText(piece), subdivide('MULTIPOINT((1e-170 1e308),(0 1e308),(1e-170 1e300),(2e-170 1e308),(3e-170 -1e308),(4e-170 1e308),(1e-170 1e308))', 5));
-- The halves of the sides of the box are compared where the sides are above the largest number.
SELECT arrayMap(piece -> asText(piece), subdivide('MULTIPOINT((-1e308 -1e308),(1.5e308 1e308),(1.5e308 -1e308),(-1e308 1e308),(0 0),(1 1e-170))', 5)),
    arrayMap(piece -> asText(piece), subdivide('MULTIPOINT((-1e308 -1e308),(1e308 1.5e308),(1e308 -1e308),(-1e308 1.5e308),(0 0),(1 1e-170))', 5));

SELECT 'The points inside of a rectangle';
SELECT asText(clipByBox2D((1e-170, 1e300)::Point, makeEnvelope(-1, 0, 1, 1e308))), asText(clipByBox2D((1e-170, 1e300)::Point, makeEnvelope(0, 0, 1, 1e308))),
    asText(clipByBox2D((0., 1e300)::Point, makeEnvelope(0, 0, 1, 1e308))), asText(clipByBox2D((1e-170, 1e300)::Point, 0, 0, 1, 1e308)),
    asText(clipByBox2D((1e-170, 1e300)::Point, 1e-170, 0, 1, 1e308)), asText(clipByBox2D((2e-170, 1e300)::Point, 1e-170, 0, 3e-170, 1e308));
SELECT asText(clipByBox2D([(1e-170, 1e300), (0., 1e300), (5., 5.)]::MultiPoint, makeEnvelope(-1, 0, 1, 1e308))),
    asText(clipByBox2D([(1e-170, 1e300), (0., 1e300), (2e-170, 1e300), (5., 5.)]::MultiPoint, 0, 0, 2e-170, 1e308)),
    asText(clipByBox2D([(1e-170, 1e300), (0., 1e300)]::MultiPoint, [(0., 0.), (1e-170, 1e308)]::MultiPoint));

SELECT 'What is calculated is in the unit of the largest coordinate, where the small one is zero';
WITH (1e-170, 1e308)::Point AS a, (0., 1e308)::Point AS b
SELECT distanceCartesian(a, b), dWithinCartesian(a, b, 0), asText(convexHullCartesian([(1e-170, 1e308), (0., 1e308)]::MultiPoint)),
    intersectsCartesian('POINT(1e-170 0)', 'LINESTRING(0 -1e308,0 1e308)'), clusterWithin([a, b], 0),
    asText(removeRepeatedPoints([(1e-170, 1e308), (0., 1e308)]::MultiPoint, 1));
