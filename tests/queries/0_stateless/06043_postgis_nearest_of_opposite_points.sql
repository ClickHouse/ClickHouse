-- The nearest of the points that are nearly opposite to a point of the sphere. The chord between two nearly opposite
-- points is 2 whatever the angle is, and its rounded square is the same for all the points within 0.2 m
-- of the opposite one, so such points are compared by the angles. The result does not depend on their order.

SELECT '-- the points in two orders, and the nearest of them alone';
SELECT distanceSpherical('POINT(0 0)', 'MULTIPOINT(180 0,179.999999 0)'), distanceSpherical('POINT(0 0)', 'MULTIPOINT(179.999999 0,180 0)'), distanceSpherical('POINT(0 0)', 'POINT(179.999999 0)');
SELECT dWithinSpherical('POINT(0 0)', 'MULTIPOINT(180 0,179.999999 0)', 20015114.3), dWithinSpherical('POINT(0 0)', 'MULTIPOINT(179.999999 0,180 0)', 20015114.3), dWithinSpherical('POINT(0 0)', 'MULTIPOINT(180 0,179.999999 0)', 20015114.2);
SELECT asText(closestPointSpherical('MULTIPOINT(180 0,179.999999 0)', 'POINT(0 0)')), asText(closestPointSpherical('MULTIPOINT(179.999999 0,180 0)', 'POINT(0 0)'));
SELECT asText(shortestLineSpherical('POINT(0 0)', 'MULTIPOINT(180 0,179.999999 0)')), asText(shortestLineSpherical('MULTIPOINT(179.999999 0,180 0)', 'POINT(0 0)'));
SELECT distanceSpheroid('POINT(0 0)', 'MULTIPOINT(180 0,179.999999 0)') = distanceSpheroid('POINT(0 0)', 'MULTIPOINT(179.999999 0,180 0)'), asText(closestPointSpheroid('MULTIPOINT(180 0,179.999999 0)', 'POINT(0 0)'));

SELECT '-- every order of the points gives one distance, the least of the distances to the points';
SELECT uniqExact(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) AS distances,
    abs(min(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) - any(arrayMin(arrayMap(p -> distanceSpherical((0., 0.)::Point, p::Point), points)))) < 1e-7 AS is_least,
    uniqExact(closestPointSpherical(arraySort(p -> cityHash64(p, number), points)::MultiPoint, (0., 0.)::Point)) AS closest_points,
    asText(any(closestPointSpherical(arraySort(p -> cityHash64(p, number), points)::MultiPoint, (0., 0.)::Point)))
FROM numbers(40), (SELECT [(180., 0.), (179.9999997, 0.), (179.9999995, 0.), (-179.9999996, 2e-7), (179.9999994, -5e-7), (-179.9999993, -2e-7)] AS points);

SELECT '-- the same with more points than are compared without a tree, and with two sets of points';
SELECT uniqExact(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) AS distances,
    abs(min(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) - any(arrayMin(arrayMap(p -> distanceSpherical((0., 0.)::Point, p::Point), points)))) < 1e-7 AS is_least
FROM numbers(20), (SELECT arrayMap(i -> (180 - 1e-9 * (i * 37 % 101), 1e-9 * (i * 53 % 97 - 48)), range(100)) AS points);

SELECT uniqExact(distanceSpherical(arraySort(p -> cityHash64(p, number), near)::MultiPoint, arraySort(p -> cityHash64(p, number + 7), far)::MultiPoint)) AS distances,
    abs(min(distanceSpherical(arraySort(p -> cityHash64(p, number), near)::MultiPoint, arraySort(p -> cityHash64(p, number + 7), far)::MultiPoint))
        - any(arrayMin(arrayMap(a -> arrayMin(arrayMap(b -> distanceSpherical(a::Point, b::Point), far)), near)))) < 1e-7 AS is_least
FROM numbers(20), (SELECT arrayMap(i -> (1e-7 * (i * 7 % 13), 1e-7 * (i * 5 % 11 - 5)), range(12)) AS near,
    arrayMap(i -> (180 - 1e-7 * (i * 37 % 23), 1e-7 * (i * 53 % 19 - 9)), range(12)) AS far);

SELECT '-- farther from the opposite point, where the search skips what is surely not nearer';
SELECT uniqExact(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) AS distances,
    abs(min(distanceSpherical((0., 0.)::Point, arraySort(p -> cityHash64(p, number), points)::MultiPoint)) - any(arrayMin(arrayMap(p -> distanceSpherical((0., 0.)::Point, p::Point), points)))) < 1e-7 AS is_least
FROM numbers(20), (SELECT arrayMap(i -> (180 - 1e-3 - 1e-9 * (i * 37 % 101), 1e-9 * (i * 53 % 97 - 48)), range(100)) AS points);

SELECT uniqExact(distanceSpherical(arraySort(p -> cityHash64(p, number), near)::MultiPoint, arraySort(p -> cityHash64(p, number + 7), far)::MultiPoint)) AS distances,
    abs(min(distanceSpherical(arraySort(p -> cityHash64(p, number), near)::MultiPoint, arraySort(p -> cityHash64(p, number + 7), far)::MultiPoint))
        - any(arrayMin(arrayMap(a -> arrayMin(arrayMap(b -> distanceSpherical(a::Point, b::Point), far)), near)))) < 1e-7 AS is_least
FROM numbers(20), (SELECT arrayMap(i -> (1e-8 * (i * 7 % 13), 1e-8 * (i * 5 % 11 - 5)), range(12)) AS near,
    arrayMap(i -> (180 - 1e-4 - 1e-8 * (i * 37 % 23), 1e-8 * (i * 53 % 19 - 9)), range(12)) AS far);

SELECT '-- the end of a line that is the nearest to the point opposite to its other end, and to a point inside of it';
SELECT distanceSpherical('POINT(0 0)', 'LINESTRING(180 0.000001,180 0.000003)') = distanceSpherical('POINT(0 0)', 'POINT(180 0.000003)'),
    distanceSpherical('POINT(0 0)', 'LINESTRING(180 0.000003,180 0.000001)') = distanceSpherical('POINT(0 0)', 'POINT(180 0.000003)'),
    asText(closestPointSpherical('LINESTRING(180 0.000001,180 0.000003)', 'POINT(0 0)')), asText(closestPointSpherical('LINESTRING(180 0.000003,180 0.000001)', 'POINT(0 0)'));
SELECT asText(closestPointSpherical('LINESTRING(180 -0.000001,180 0.000003)', 'POINT(0 0)')), asText(closestPointSpherical('LINESTRING(180 0.000003,180 -0.000001)', 'POINT(0 0)'));
SELECT lineLocatePointSpherical('LINESTRING(180 0.000001,180 0.000003)', 'POINT(0 0)'), lineLocatePointSpherical('LINESTRING(180 0.000003,180 0.000001)', 'POINT(0 0)'),
    lineLocatePointSpherical('LINESTRING(180 0.000001,180 0.000002,180 0.000003,179.9999995 0.000003)', 'POINT(0 0)'),
    lineLocatePointSpherical('LINESTRING(179.9999995 0.000003,180 0.000003,180 0.000002,180 0.000001)', 'POINT(0 0)');
