-- A polygon dictionary keeps its points in `Float32`, and a point is looked up after it is rounded to `Float32`.
-- The coordinates are compared with the tolerance of single precision: a point that is within it of a border
-- is on the border, and belongs to the polygon. The answers below are pinned for points on and next to the borders.

DROP DICTIONARY IF EXISTS polygons_near_borders_dict;
DROP TABLE IF EXISTS polygons_near_borders;

CREATE TABLE polygons_near_borders (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons_near_borders VALUES
    ([[[(7.9, 3.2), (4.5, 8.8), (8.3, 6.7)]]], 'triangle'),
    ([[[(-9999994., -9999992.), (-9999993., -9999996.), (-9999993., -9999995.)]]], 'far triangle'),
    ([[[(-1, -1), (-1, 1), (1, 1), (1, -1)], [(0.5, -0.5), (0.5, 0.5), (0.75, 0.5), (0.75, -0.5)]]], 'square with a hole');

CREATE DICTIONARY polygons_near_borders_dict
(
    key Array(Array(Array(Tuple(Float64, Float64)))),
    name String DEFAULT 'none'
)
PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons_near_borders' DB currentDatabase()))
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE());

-- A point next to the border of the hole: within the tolerance it is on the border, so it is in the square.
SELECT dictGet('polygons_near_borders_dict', 'name', (toFloat64(0.50000006), toFloat64(0)));
-- And a point that is inside the hole.
SELECT dictGet('polygons_near_borders_dict', 'name', (toFloat64(0.6), toFloat64(0)));
-- A point on an edge of the triangle, as far as `Float64` can tell.
SELECT dictGet('polygons_near_borders_dict', 'name', (7.5600000000000005, 3.7600000000000002));

-- Points along the three edges of the triangle.
WITH [(7.9, 3.2), (4.5, 8.8), (8.3, 6.7), (7.9, 3.2)] AS vertices
SELECT 'edges of the triangle', count(), countIf(name = 'triangle'), sum(cityHash64(x, y, name))
FROM
(
    SELECT
        vertices[edge].1 + (vertices[edge + 1].1 - vertices[edge].1) * step / 300 AS x,
        vertices[edge].2 + (vertices[edge + 1].2 - vertices[edge].2) * step / 300 AS y,
        dictGet('polygons_near_borders_dict', 'name', (x, y)) AS name
    FROM (SELECT arrayJoin([1, 2, 3]) AS edge, arrayJoin(range(301)) AS step)
);

-- Whole numbers around the triangle that is far from the origin: the step of `Float32` is 1 there.
SELECT 'around the far triangle', count(), countIf(name = 'far triangle'), sum(cityHash64(x, y, name))
FROM
(
    SELECT
        -9999999. + dx AS x,
        -10000001. + dy AS y,
        dictGet('polygons_near_borders_dict', 'name', (x, y)) AS name
    FROM (SELECT arrayJoin(range(12)) AS dx, arrayJoin(range(14)) AS dy)
);

SELECT x, y, dictGet('polygons_near_borders_dict', 'name', (x, y))
FROM (SELECT -9999995. + dx AS x, -9999997. + dy AS y FROM (SELECT arrayJoin(range(4)) AS dx, arrayJoin(range(7)) AS dy))
ORDER BY x, y;

-- Points next to the borders of the hole and of the square, a few steps of `Float32` apart.
SELECT 'around the hole', count(), countIf(name = 'square with a hole'), sum(cityHash64(x, y, name))
FROM
(
    SELECT
        base_x + step_x * 2.9802322387695312e-8 AS x,
        base_y + step_y * 2.9802322387695312e-8 AS y,
        dictGet('polygons_near_borders_dict', 'name', (x, y)) AS name
    FROM
    (
        SELECT
            arrayJoin([0.5, 0.75, 1., -1., 0.6]) AS base_x,
            arrayJoin([0., 0.25, 0.5, -0.5, 1., -1.]) AS base_y,
            arrayJoin(range(13)) - 6 AS step_x,
            arrayJoin(range(13)) - 6 AS step_y
    )
);

SELECT x, dictGet('polygons_near_borders_dict', 'name', (x, 0.))
FROM (SELECT 0.5 + (arrayJoin(range(13)) - 6) * 2.9802322387695312e-8 AS x)
ORDER BY x;

DROP DICTIONARY polygons_near_borders_dict;
DROP TABLE polygons_near_borders;
