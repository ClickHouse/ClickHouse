-- The output of `MVTEncodeGeom` for generated polygons that need repair: random self-intersecting rings, large rings
-- with many holes, rings that touch each other, rings that overlap along lines; clipped by the tile and not.

SELECT 'random rings', clip, count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT clip, MVTEncodeGeom([arrayMap(i -> (((cityHash64(n, i, 1) % 20000) / 1000.0 - 10.0), ((cityHash64(n, i, 2) % 20000) / 1000.0 - 10.0)), range(3 + n % 20))]::Polygon, 4, 8, 7, 4096, 64, clip) AS g
    FROM (SELECT number AS n FROM numbers(3000)), (SELECT arrayJoin([false, true]) AS clip)
)
GROUP BY clip ORDER BY clip;

SELECT 'tiny rings at high zoom', count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT MVTEncodeGeom([arrayMap(i -> ((1.0 + (cityHash64(n, i, 1) % 1000) / 1e7), (1.0 + (cityHash64(n, i, 2) % 1000) / 1e7)), range(3 + n % 12))]::Polygon, 20, 527201, 521374, 4096, 16, true) AS g
    FROM (SELECT number AS n FROM numbers(3000))
);

SELECT 'overlapping squares', clip, count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT clip, MVTEncodeGeom(arrayMap(k -> [[(x0 + k * 0.3, y0), (x0 + k * 0.3 + 1, y0), (x0 + k * 0.3 + 1, y0 + 1), (x0 + k * 0.3, y0 + 1), (x0 + k * 0.3, y0)]], range(1 + n % 7))::MultiPolygon, 5, 16, 15, 4096, 8, clip) AS g
    FROM (SELECT number AS n, (cityHash64(n) % 400) / 100.0 - 2 AS x0, (cityHash64(n, 1) % 400) / 100.0 - 2 AS y0 FROM numbers(3000)), (SELECT arrayJoin([false, true]) AS clip)
)
GROUP BY clip ORDER BY clip;

-- A ring of 400 points with 100 holes, some of them crossing each other and the ring.
SELECT 'ring with holes', clip, count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT clip, MVTEncodeGeom(arrayConcat(
        [arrayMap(i -> (3 * (1 + (cityHash64(n, i) % 10) / 400.0) * cos(2 * pi() * i / 400), 3 * (1 + (cityHash64(n, i) % 10) / 400.0) * sin(2 * pi() * i / 400)), range(400))],
        arrayMap(k -> arrayMap(j -> (((cityHash64(n, k, 1) % 400) / 100.0 - 2) + (0.1 + (k % 3) * 0.05) * cos(2 * pi() * j / 8), ((cityHash64(n, k, 2) % 400) / 100.0 - 2) + (0.1 + (k % 3) * 0.05) * sin(2 * pi() * j / 8)), range(8)), range(100)))::Polygon,
        7, 64, 63, 4096, 64, clip) AS g
    FROM (SELECT number AS n FROM numbers(60)), (SELECT arrayJoin([false, true]) AS clip)
)
GROUP BY clip ORDER BY clip;

-- Squares on a grid that share edges and vertices.
SELECT 'touching squares', clip, count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT clip, MVTEncodeGeom(arrayMap(k -> [[
            ((k % 8) * 0.5 - 2, intDiv(k, 8) * 0.5 - 2), ((k % 8) * 0.5 - 1.5, intDiv(k, 8) * 0.5 - 2),
            ((k % 8) * 0.5 - 1.5, intDiv(k, 8) * 0.5 - 1.5), ((k % 8) * 0.5 - 2, intDiv(k, 8) * 0.5 - 1.5),
            ((k % 8) * 0.5 - 2, intDiv(k, 8) * 0.5 - 2)]], arrayFilter(k -> cityHash64(n, k) % 3 != 0, range(64)))::MultiPolygon,
        6, 32, 31, 4096, 64, clip) AS g
    FROM (SELECT number AS n FROM numbers(200)), (SELECT arrayJoin([false, true]) AS clip)
)
GROUP BY clip ORDER BY clip;

-- Rings that go out along a zigzag and come back along the same points, with a loop at the far end.
SELECT 'retraced rings', count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT MVTEncodeGeom([arrayConcat(stem, [(1., 3.5), (1.1, 3.5), (1.1, 3.), (1., 3.)], arrayReverse(stem), [(-1., 4.)])]::Polygon, 0, 0, 0, 2000000000, 0, true) AS g
    FROM (SELECT arrayMap(i -> (toFloat64(i) / (1000 + n), 2. + toFloat64(i % (2 + n % 3))), range(1000 + n)) AS stem FROM (SELECT number AS n FROM numbers(20)))
);

-- Rectangles that overlap along their horizontal edges: the overlapping parts of the edges cancel.
SELECT 'rectangles on shared lines', clip, count(), countIf(g IS NOT NULL), sum(cityHash64(toString(g)))
FROM
(
    SELECT clip, MVTEncodeGeom(arrayMap(k -> [[(x0 - k * 0.01, -2.), (x0 + 3 - k * 0.01, -2.), (x0 + 3 - k * 0.01, 2.), (x0 - k * 0.01, 2.)]], range(1 + n % 50))::MultiPolygon, 5, 16, 15, 4096, 8, clip) AS g
    FROM (SELECT number AS n, (cityHash64(n) % 400) / 100.0 - 2 AS x0 FROM numbers(300)), (SELECT arrayJoin([false, true]) AS clip)
)
GROUP BY clip ORDER BY clip;

-- Two polygons that share edges: the shared edges cancel and the polygons merge.
SELECT 'shared edges', wkt(MVTEncodeGeom([[[(0., 0.), (1., 0.), (1., 1.), (0., 1.)]], [[(1., 0.), (2., 0.), (2., 1.), (1., 1.)]], [[(0., 1.), (2., 1.), (2., 2.), (0., 2.)]]]::MultiPolygon, 5, 16, 15, 4096, 8, true));

-- Many long, parallel, disjoint strips: their bounding boxes overlap each other.
SELECT 'parallel strips', clip, length(toString(g)), cityHash64(toString(g))
FROM
(
    SELECT clip, MVTEncodeGeom(arrayMap(i -> [[(-100. + i / 1000., -40.), (-99.9996 + i / 1000., -40.), (0.0004 + i / 1000., 40.), (i / 1000., 40.)]], range(5000))::MultiPolygon, 0, 0, 0, 360000000, 0, clip) AS g
    FROM (SELECT arrayJoin([false, true]) AS clip)
)
ORDER BY clip;
