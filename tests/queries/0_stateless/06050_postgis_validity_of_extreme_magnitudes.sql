-- The validity of a polygon is decided by the signs of differences of products of two coordinates. With coordinates
-- of extreme magnitudes the products are not numbers, or are zeros, and a crossing of two segments between their
-- points was not seen: the check looked at the magnitude only after it had found an error, to locate it.
-- A polygon that crosses itself was valid, and `makeValid` returned it as it was.

SELECT 'a ring that crosses itself between its points';
WITH 'POLYGON((0 0,4 4,-1 3,5 1,0 0))' AS p
SELECT geometryIsValid(p), geometryIsValid(geometryScale(p, 1e200, 1e200)), geometryIsValid(geometryScale(p, 1e-200, 1e-200)),
    geometryIsValid(geometryScale(p, 1e300, 1e300)), geometryIsValid(geometryScale(p, 1e-300, 1e-300));
WITH 'POLYGON((0 0,4 4,-1 3,5 1,0 0))' AS p
SELECT geometryIsValidReason(p), geometryIsValidReason(geometryScale(p, 1e200, 1e200)), geometryIsValidReason(geometryScale(p, 1e-200, 1e-200));
WITH 'POLYGON((0 0,4 4,-1 3,5 1,0 0))' AS p
SELECT geometryIsValidDetail(p), geometryIsValidDetail(geometryScale(p, 1e200, 1e200)), geometryIsValidDetail(geometryScale(p, 1e-200, 1e-200));

SELECT 'the values of the geometry types';
WITH [[(0., 0.), (4., 4.), (-1., 3.), (5., 1.), (0., 0.)]]::Polygon AS p
SELECT geometryIsValid(p), geometryIsValid(geometryScale(p, 1e200, 1e200)), geometryIsValid(geometryScale(p, 1e-200, 1e-200));
WITH [[[(0., 0.), (4., 4.), (-1., 3.), (5., 1.), (0., 0.)]]]::MultiPolygon AS p
SELECT geometryIsValid(p), geometryIsValid(geometryScale(p, 1e200, 1e200)), geometryIsValid(geometryScale(p, 1e-200, 1e-200));
WITH [[(0., 0.), (4., 4.), (-1., 3.), (5., 1.), (0., 0.)]]::Polygon::Geometry AS p
SELECT geometryIsValid(p), geometryIsValid(geometryScale(p, 1e200, 1e200)), geometryIsValid(geometryScale(p, 1e-200, 1e-200));

SELECT 'it is made valid';
WITH 'POLYGON((0 0,4 4,-1 3,5 1,0 0))' AS p
SELECT asText(makeValid(p)), asText(makeValid(geometryScale(p, exp2(600), exp2(600)))) = asText(geometryScale(makeValid(p), exp2(600), exp2(600))),
    asText(makeValid(geometryScale(p, exp2(-600), exp2(-600)))) = asText(geometryScale(makeValid(p), exp2(-600), exp2(-600)));
WITH 'POLYGON((0 0,4 4,-1 3,5 1,0 0))' AS p
SELECT geometryIsValid(makeValid(geometryScale(p, 1e200, 1e200))), geometryIsValid(makeValid(geometryScale(p, 1e-200, 1e-200))),
    geometryIsValid(makeValid(geometryScale(p, 1e200, 1e200), 'method=structure')), geometryIsValid(makeValid(geometryScale(p, 1e-200, 1e-200), 'method=structure'));

-- A multiplication by a power of two changes no digit, so the verdict, the error and its location are the ones of
-- the same polygon in another unit: for every unit from 2^-1000 to 2^1000, and for polygons with every kind of error.
SELECT 'the units';
CREATE TEMPORARY TABLE polygons (name String, p String) ENGINE = Memory;
INSERT INTO polygons VALUES
    ('a ring that crosses itself', 'POLYGON((0 0,4 4,-1 3,5 1,0 0))'),
    ('a hole that crosses the shell', 'POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,12 5,6 8,3 3))'),
    ('a hole outside of the shell', 'POLYGON((0 0,4 1,3 5,0 0),(6 6,8 6.5,7 9,6 6))'),
    ('a hole in a hole', 'POLYGON((0 0,12 1,11 12,0 0),(4 2,10 3,9 9,4 2),(6 4,8 4.5,7.5 6,6 4))'),
    ('a spike', 'POLYGON((0 0,8 0,8 5,4 5,4.5 9,4 5,0 5,0 0))'),
    ('parts that overlap', 'MULTIPOLYGON(((0 0,6 1,5 7,0 0)),((2 2,9 3,4 9,2 2)))'),
    ('a part in a part', 'MULTIPOLYGON(((0 0,12 1,11 12,0 0)),((6 4,8 4.5,7.5 6,6 4)))'),
    ('an interior that is cut', 'POLYGON((0 0,12 0,12 12,0 12,0 0),(6 0,9 6,6 12,3 6,6 0))'),
    ('a valid polygon with a hole that touches the shell', 'POLYGON((0 0,12 4,4 12,0 0),(6 2,7 5,4 5,6 2))'),
    ('a valid polygon with points on one line', 'POLYGON((0 0,3 1,6 2,9 3,7 8,0 0))'),
    ('valid parts that touch', 'MULTIPOLYGON(((0 0,6 1,5 7,0 0)),((6 1,9 3,8 0.5,6 1)))');

SELECT name, geometryIsValidReason(p) FROM polygons ORDER BY name;

SELECT count(), countIf(geometryIsValid(geometryScale(p, s, s)) != geometryIsValid(p)),
    countIf(geometryIsValidDetail(geometryScale(p, s, s)).2 != geometryIsValidDetail(p).2),
    countIf(NOT geometryIsValid(p) AND geometryIsValidDetail(geometryScale(p, s, s)).3
        != (geometryIsValidDetail(p).3.1 * s, geometryIsValidDetail(p).3.2 * s)::Point)
FROM polygons, (SELECT reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 1000 + number), 52)) AS s FROM numbers(2001)) AS units;

-- What `makeValid` returns for a polygon in another unit is what it returns for the polygon, in that unit.
SELECT count(), countIf(asBinary(makeValid(geometryScale(p, s, s))) != asBinary(geometryScale(makeValid(p), s, s)))
FROM polygons, (SELECT reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 1000 + 40 * number), 52)) AS s FROM numbers(51)) AS units;
