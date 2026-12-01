-- The results of the functions of polygons on generated polygons: an octagon-like star around a center with
-- a pseudo-random integer radius in each of eight directions, optionally with a hole of the same kind.
-- The coordinates are small integers, so pairs of polygons touch at vertices, share parts of edges and coincide
-- much more often than polygons with arbitrary coordinates do: these are the cases where an implementation
-- of set operations on polygons can go wrong.
-- For every function: the number of rows with a non-trivial result, and a hash of all results.

DROP TABLE IF EXISTS generated_polygons;

CREATE TABLE generated_polygons (id UInt32, p Polygon, q Polygon, s Polygon, mp MultiPolygon, mq MultiPolygon) ENGINE = Memory;

INSERT INTO generated_polygons
WITH
    [(1, 0), (1, 1), (0, 1), (-1, 1), (-1, 0), (-1, -1), (0, -1), (1, -1)] AS directions,
    -- A closed counterclockwise star: the radius in the direction `i` is `base + hash % spread`.
    (cx, cy, seed, base, spread) -> arrayMap(
        i -> (toFloat64(cx + (base + cityHash64(seed, i % 8) % spread) * directions[i % 8 + 1].1),
              toFloat64(cy + (base + cityHash64(seed, i % 8) % spread) * directions[i % 8 + 1].2)),
        range(9)) AS star,
    -- The exterior ring has radii from 4 to 9; a hole, if any, has radii from 1 to 2, so it is inside.
    (cx, cy, seed) -> if(cityHash64(seed, 100) % 3 = 0,
        [star(cx, cy, seed, 4, 6), arrayReverse(star(cx, cy, seed + 1000000, 1, 2))],
        [star(cx, cy, seed, 4, 6)]) AS polygon
SELECT
    number AS id,
    polygon(0, 0, number) AS p,
    -- Near enough to overlap `p`, to touch it, or to be apart from it.
    polygon(toInt64(cityHash64(number, 201) % 37) - 18, toInt64(cityHash64(number, 202) % 37) - 18, number + 500000) AS q,
    -- A small polygon near the center of `p`: inside it, or across its hole.
    [star(toInt64(cityHash64(number, 205) % 7) - 3, toInt64(cityHash64(number, 206) % 7) - 3, number + 4000000, 1, 3)] AS s,
    [polygon(0, 0, number), polygon(24, toInt64(cityHash64(number, 203) % 9) - 4, number + 2000000)] AS mp,
    [polygon(toInt64(cityHash64(number, 201) % 37) - 18, toInt64(cityHash64(number, 202) % 37) - 18, number + 500000),
     polygon(toInt64(cityHash64(number, 204) % 30), 22, number + 3000000)] AS mq
FROM numbers(3000);

SELECT 'polygons', count(), sum(length(p)), sum(length(q)), sum(cityHash64(toString(p), toString(q), toString(s), toString(mp), toString(mq))) FROM generated_polygons;

SELECT 'polygonsIntersectCartesian', sum(polygonsIntersectCartesian(p, q)), sum(polygonsIntersectCartesian(mp, mq)) FROM generated_polygons;
SELECT 'polygonsIntersectSpherical', sum(polygonsIntersectSpherical(p, q)), sum(polygonsIntersectSpherical(mp, mq)) FROM generated_polygons;
SELECT 'polygonsWithinCartesian', sum(polygonsWithinCartesian(s, p)), sum(polygonsWithinCartesian(p, s)), sum(polygonsWithinCartesian(q, p)), sum(polygonsWithinCartesian(s, mp)) FROM generated_polygons;
SELECT 'polygonsWithinSpherical', sum(polygonsWithinSpherical(s, p)), sum(polygonsWithinSpherical(p, s)), sum(polygonsWithinSpherical(q, p)), sum(polygonsWithinSpherical(s, mp)) FROM generated_polygons;
-- A polygon is equal to itself written from another point of every ring.
SELECT 'polygonsEqualsCartesian', sum(polygonsEqualsCartesian(p, q)), sum(polygonsEqualsCartesian(p, p)), sum(polygonsEqualsCartesian(mp, mq)),
    sum(polygonsEqualsCartesian(p, arrayMap(ring -> arrayPushBack(arrayRotateLeft(arrayPopBack(ring), 3), arrayRotateLeft(arrayPopBack(ring), 3)[1]), p)::Polygon))
FROM generated_polygons;
SELECT 'polygonsDistanceCartesian', countIf(polygonsDistanceCartesian(p, q) > 0), sum(cityHash64(polygonsDistanceCartesian(p, q))), sum(cityHash64(polygonsDistanceCartesian(mp, mq))) FROM generated_polygons;
SELECT 'polygonsDistanceSpherical', countIf(polygonsDistanceSpherical(p, q) > 0), sum(cityHash64(polygonsDistanceSpherical(p, q))), sum(cityHash64(polygonsDistanceSpherical(mp, mq))) FROM generated_polygons;

SELECT 'polygonAreaCartesian', sum(cityHash64(polygonAreaCartesian(p))), sum(cityHash64(polygonAreaCartesian(mq))) FROM generated_polygons;
SELECT 'polygonAreaSpherical', sum(cityHash64(polygonAreaSpherical(p))), sum(cityHash64(polygonAreaSpherical(mq))) FROM generated_polygons;
SELECT 'polygonPerimeterCartesian', sum(cityHash64(polygonPerimeterCartesian(p))), sum(cityHash64(polygonPerimeterCartesian(mq))) FROM generated_polygons;
SELECT 'polygonPerimeterSpherical', sum(cityHash64(polygonPerimeterSpherical(p))), sum(cityHash64(polygonPerimeterSpherical(mq))) FROM generated_polygons;
SELECT 'polygonConvexHullCartesian', sum(cityHash64(toString(polygonConvexHullCartesian(p)))), sum(cityHash64(toString(polygonConvexHullCartesian(mq)))) FROM generated_polygons;

SELECT 'polygonsUnionCartesian', sum(length(polygonsUnionCartesian(p, q))), sum(cityHash64(toString(polygonsUnionCartesian(p, q)))),
    sum(cityHash64(toString(polygonsUnionCartesian(mp, mq)))), sum(cityHash64(toString(polygonsUnionCartesian(mp, q)))) FROM generated_polygons;
SELECT 'polygonsIntersectionCartesian', sum(length(polygonsIntersectionCartesian(p, q))), sum(cityHash64(toString(polygonsIntersectionCartesian(p, q)))),
    sum(cityHash64(toString(polygonsIntersectionCartesian(mp, mq)))), sum(cityHash64(toString(polygonsIntersectionCartesian(mp, q)))) FROM generated_polygons;
SELECT 'polygonsSymDifferenceCartesian', sum(length(polygonsSymDifferenceCartesian(p, q))), sum(cityHash64(toString(polygonsSymDifferenceCartesian(p, q)))),
    sum(cityHash64(toString(polygonsSymDifferenceCartesian(mp, mq)))), sum(cityHash64(toString(polygonsSymDifferenceCartesian(mp, q)))) FROM generated_polygons;
SELECT 'set operations with the small polygon', sum(cityHash64(toString(polygonsUnionCartesian(p, s)))), sum(cityHash64(toString(polygonsIntersectionCartesian(p, s)))),
    sum(cityHash64(toString(polygonsSymDifferenceCartesian(s, p)))), sum(cityHash64(toString(polygonsIntersectionSpherical(s, mp)))) FROM generated_polygons;
SELECT 'polygonsUnionSpherical', sum(length(polygonsUnionSpherical(p, q))), sum(cityHash64(toString(polygonsUnionSpherical(p, q)))),
    sum(cityHash64(toString(polygonsUnionSpherical(mp, mq)))) FROM generated_polygons;
SELECT 'polygonsIntersectionSpherical', sum(length(polygonsIntersectionSpherical(p, q))), sum(cityHash64(toString(polygonsIntersectionSpherical(p, q)))),
    sum(cityHash64(toString(polygonsIntersectionSpherical(mp, mq)))) FROM generated_polygons;
SELECT 'polygonsSymDifferenceSpherical', sum(length(polygonsSymDifferenceSpherical(p, q))), sum(cityHash64(toString(polygonsSymDifferenceSpherical(p, q)))),
    sum(cityHash64(toString(polygonsSymDifferenceSpherical(mp, mq)))) FROM generated_polygons;

SELECT 'wkt', sum(cityHash64(wkt(p))), sum(cityHash64(wkt(mq))) FROM generated_polygons;
SELECT 'readWKT', countIf(readWKTPolygon(wkt(p)) = p), countIf(readWKTMultiPolygon(wkt(mq)) = mq) FROM generated_polygons;
SELECT 'svg', sum(cityHash64(svg(p))), sum(cityHash64(svg(mq, 'fill: none'))) FROM generated_polygons;

-- The polygons with holes of the first rows in full.
SELECT id, polygonsUnionCartesian(p, q), polygonsIntersectionCartesian(p, q), polygonsSymDifferenceCartesian(p, q), polygonsSymDifferenceCartesian(p, s)
FROM generated_polygons WHERE length(p) > 1 AND polygonsIntersectCartesian(p, q) ORDER BY id LIMIT 3 FORMAT Vertical;

DROP TABLE generated_polygons;
