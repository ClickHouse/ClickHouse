-- `makeValid` removes the points with a NaN or an infinite coordinate, and repairs what is left as it repairs the geometry
-- without these points: also when the coordinates are so large or so small that the geometry is calculated in another unit.
-- The hole of the polygon crosses its exterior ring: `method=structure` cuts the hole out of the exterior ring (the area 8),
-- and it does not add what the hole has outside of the ring (the area 80).

SELECT '-- A NaN in a text';
WITH
    'POLYGON((0 0,8e160 0,8e160 8e160,0 8e160,0 0),(-2e160 4e160,4e160 10e160,10e160 4e160,4e160 -2e160,-2e160 4e160))' AS p,
    replaceOne(p, '0 0,', '0 0,NaN 0,') AS q
SELECT
    round(areaCartesian(geometryScale(makeValid(p, 'method=structure'), 1e-160, 1e-160)), 6),
    round(areaCartesian(geometryScale(makeValid(q, 'method=structure'), 1e-160, 1e-160)), 6),
    asText(makeValid(q, 'method=structure')) = asText(makeValid(p, 'method=structure')),
    asText(makeValid(q)) = asText(makeValid(p));

SELECT '-- Infinite coordinates and NaN, in the exterior ring and in the hole';
WITH
    [[(0., 0.), (8e160, 0.), (8e160, 8e160), (0., 8e160), (0., 0.)], [(-2e160, 4e160), (4e160, 10e160), (10e160, 4e160), (4e160, -2e160), (-2e160, 4e160)]]::Polygon AS p,
    [[(0., 0.), (inf, 0.), (8e160, 0.), (8e160, 8e160), (0., 8e160), (0., 0.)], [(-2e160, 4e160), (4e160, 10e160), (10e160, 4e160), (4e160, -2e160), (-2e160, 4e160)]]::Polygon AS r,
    [[(0., 0.), (8e160, 0.), (8e160, -inf), (8e160, 8e160), (0., 8e160), (0., 0.)], [(-2e160, 4e160), (nan, nan), (4e160, 10e160), (10e160, 4e160), (4e160, -2e160), (-2e160, 4e160)]]::Polygon AS s
SELECT
    round(areaCartesian(geometryScale(makeValid(p, 'method=structure'), 1e-160, 1e-160)), 6),
    round(areaCartesian(geometryScale(makeValid(r, 'method=structure'), 1e-160, 1e-160)), 6),
    round(areaCartesian(geometryScale(makeValid(s, 'method=structure'), 1e-160, 1e-160)), 6),
    asText(makeValid(r, 'method=structure')) = asText(makeValid(p, 'method=structure')),
    asText(makeValid(s, 'method=structure')) = asText(makeValid(p, 'method=structure')),
    asText(makeValid(r)) = asText(makeValid(p)),
    asText(makeValid(s)) = asText(makeValid(p));

SELECT '-- Small coordinates, and the rows of a column';
WITH
    [[(0., 0.), (8e-160, 0.), (8e-160, 8e-160), (0., 8e-160), (0., 0.)], [(-2e-160, 4e-160), (4e-160, 10e-160), (10e-160, 4e-160), (4e-160, -2e-160), (-2e-160, 4e-160)]]::Polygon AS p,
    [[(0., 0.), (nan, 0.), (8e-160, 0.), (8e-160, 8e-160), (0., 8e-160), (0., 0.)], [(-2e-160, 4e-160), (4e-160, 10e-160), (10e-160, 4e-160), (4e-160, -2e-160), (-2e-160, 4e-160)]]::Polygon AS r
SELECT
    round(areaCartesian(geometryScale(makeValid(p, 'method=structure'), 1e160, 1e160)), 6),
    round(areaCartesian(geometryScale(makeValid(r, 'method=structure'), 1e160, 1e160)), 6),
    asText(makeValid(r, 'method=structure')) = asText(makeValid(p, 'method=structure')),
    asText(makeValid(r)) = asText(makeValid(p));
SELECT number, round(areaCartesian(geometryScale(makeValid(g, 'method=structure'), 1e-160, 1e-160)), 6)
FROM
(
    SELECT number, replaceOne('POLYGON((0 0,8e160 0,8e160 8e160,0 8e160,0 0),(-2e160 4e160,4e160 10e160,10e160 4e160,4e160 -2e160,-2e160 4e160))', '0 0,', if(number % 2 = 1, '0 0,NaN 0,', '0 0,')) AS g
    FROM numbers(4)
)
ORDER BY number;

SELECT '-- A line';
WITH
    [(0., 0.), (4e170, 4e170), (nan, 1.), (4e170, 0.), (0., 4e170)]::LineString AS l,
    [(0., 0.), (4e170, 4e170), (4e170, 0.), (0., 4e170)]::LineString AS m
SELECT asText(makeValid(l)) = asText(makeValid(m)), asText(makeValid(l, 'method=structure')) = asText(makeValid(m, 'method=structure')), asText(makeValid(l, 'method=structure'));
