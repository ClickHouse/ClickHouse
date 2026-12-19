-- The functions that are a formula of a few steps on the coordinates (the transformations, the tiles, the cells
-- of a grid, the smoothing, the rounding to a grid) at the end of the range of Float64. The difference of -1e308 and
-- 1e308 is not a number, and neither is the double of 1e308, but a result that such a step is on the way to can be
-- one: a function returns it. A coordinate of a result that is beyond the range is infinite.

SELECT '-- the tiles of the bounds from -1e308 to 1e308, whose width is not a number';
SELECT asText(tileEnvelope(0, 0, 0, 'LINESTRING(-1e308 -1e308,1e308 1e308)'));
SELECT asText(tileEnvelope(1, x, y, 'LINESTRING(-1e308 -1e308,1e308 1e308)')) FROM (SELECT arrayJoin([(0, 0), (1, 0), (0, 1), (1, 1)]) AS t, t.1 AS x, t.2 AS y);
SELECT asText(tileEnvelope(1, 1, 1, 'LINESTRING(-1e308 -1e308,1e308 1e308)', 0.25)),
    asText(tileEnvelope(2, 3, 0, 'LINESTRING(-1e308 -1e308,1e308 1e308)', -0.25));
SELECT asText(tileEnvelope(31, 2147483647, 0, 'LINESTRING(-1e308 -1e308,1e308 1e308)'));
SELECT asText(tileEnvelope(1, 0, 0, 'LINESTRING(-1.7e308 -1.7e308,5e-324 1.7e308)'));
-- A margin that is not a number is not hidden, and an infinite one takes the whole bounds, as with the usual bounds.
SELECT asText(tileEnvelope(1, 1, 1, 'LINESTRING(-1e308 -1e308,1e308 1e308)', nan)), asText(tileEnvelope(1, 1, 1, 'LINESTRING(-1 -1,1 1)', nan));
SELECT asText(tileEnvelope(1, 1, 1, 'LINESTRING(-1e308 -1e308,1e308 1e308)', inf)), asText(tileEnvelope(1, 1, 1, 'LINESTRING(-1 -1,1 1)', inf));

SELECT '-- the smoothing of a line between the ends of the range';
SELECT asText(chaikinSmoothing('LINESTRING(-1e308 -1e308,1e308 1e308,-1e308 1e308)', 1));
SELECT asText(chaikinSmoothing('POLYGON((-1e308 -1e308,1e308 -1e308,1e308 1e308,-1e308 1e308,-1e308 -1e308))', 2));

SELECT '-- a transformation whose result is a number although a term of it is not';
SELECT asText(geometryAffine('POINT(-1e308 1e308)', 1, 2, 3, 4, 0, 0)),
    asText(geometryAffine('LINESTRING(-1e308 1e308,1 2,0 0)', 1, 2, 3, 4, 5, 6));
SELECT asText(geometryRotate('LINESTRING(1e308 1e308,1.2e308 1e308)', pi() / 2, 1e308, 1e308)),
    asText(geometryRotate('LINESTRING(1e308 1e308,1.2e308 1e308)', pi() / 2, 'POINT(1e308 1e308)')),
    asText(geometryRotate('LINESTRING(1e300 1e300,1.2e300 1e300)', pi() / 2, 1e300, 1e300));
SELECT asText(geometryScale('LINESTRING(1e308 1e308,-1e308 5e307)', 'POINT(0.5 0.25)', 'POINT(-1e308 -1e308)')),
    asText(geometryScale('POINT(1e308 1e308)', 'POINT(0 0)', 'POINT(-1e308 -1e308)'));
SELECT asText(geometryTransScale('POINT(-1e308 1e308)', 1.5e308, -1.5e308, 2, 2));
-- The two products are equal and are not numbers, and what is left of the sum is the smallest of its terms.
SELECT asText(geometryAffine('POINT(1e200 -1e200)', 1e200, 1e200, 0, 0, 1e-320, 7));

SELECT '-- a coordinate that is beyond the range is infinite';
SELECT asText(geometryAffine('POINT(1e308 1e308)', 1, 2, 3, 4, 0, 0)),
    asText(geometryScale('POINT(1e300 -1e300)', 1e300, 1e300)),
    asText(geometryTransScale('POINT(1e308 1e308)', 1e308, 1e308, 2, 2)),
    asText(geometryRotate('POINT(1e308 1e308)', pi(), 'POINT(1.5e308 1.5e308)')),
    asText(geometryScale('POINT(1 1)', 'POINT(2 3)', 'POINT(1e308 -1e308)'));

SELECT '-- the cells of a grid whose origin is at the other end of the range';
SELECT asText(squareGridCell(1e308, 2, 2, 'POINT(-1.7e308 -1.7e308)'));
SELECT asText(hexagonGridCell(5e307, 4, 1, 'POINT(-1.7e308 -1.7e308)'));
SELECT asText(squareGridCell(1e308, 3, 0, 'POINT(-1.7e308 0)'));
-- The column of the cells that the bounds are in is found although the bounds less the size of a cell are not a number.
SELECT arrayMap(cell -> asText(cell), hexagonGrid(2e307, 'LINESTRING(-1.599e308 1e306,-1.55e308 1e307)'));
SELECT arrayMap(cell -> asText(cell), hexagonGrid(2e299, 'LINESTRING(-1.599e300 1e298,-1.55e300 1e299)'));
-- A cell that is larger than the largest number: the step from a column to the next one is not a number.
SELECT arrayMap(cell -> asText(cell), hexagonGrid(1.5e308, 'LINESTRING(-1e307 -1e307,1e307 1e307)'));
SELECT length(hexagonGrid(1.5e308, 'LINESTRING(-1e308 -1e307,1e308 1e307)')), length(hexagonGrid(1.5e300, 'LINESTRING(-1e300 -1e299,1e300 1e299)'));

SELECT '-- a grid that is finer than the numbers next to the coordinates, and one from the other end of the range';
SELECT asText(snapToGrid('POINT(1e300 -1e300)', 1e-300)), asText(snapToGrid('LINESTRING(0 0,1 1,2 3)', 1e-320));
SELECT asText(snapToGrid('POINT(1e308 9.4e307)', -1e308, -1e308, 1e307, 1e307)),
    asText(snapToGrid('LINESTRING(1e308 9.4e307,-9.96e307 0)', 'POINT(-1e308 -1e308)', 1e307, 1e307, 0, 0)),
    asText(snapToGrid('POINT(1e300 9.4e299)', -1e300, -1e300, 1e299, 1e299));

SELECT '-- the number of results that are not the result of the usual scale multiplied by the power of two';

DROP TABLE IF EXISTS scales;
CREATE TABLE scales (k Int32, s Float64 MATERIALIZED reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 + k), 52))) ENGINE = Memory;
-- The coordinates of the shapes are up to 6.5, so in the unit of 2^1021 they are up to 0.8 of the largest number.
INSERT INTO scales VALUES (1021), (1020), (1000);

DROP TABLE IF EXISTS shapes;
CREATE TABLE shapes (id UInt8, g String) ENGINE = Memory;
INSERT INTO shapes VALUES
    (1, 'MULTIPOINT(-5.5 -5.5,-2.5 0.5,1.5 -3.5,5.5 2.5,-0.5 -1.5,3.5 -4.5,-3.5 2.5,6.5 6.5)'),
    (2, 'LINESTRING(-6.5 -6.5,-3.5 -1.5,0.5 -4.5,4.5 2.5,6.5 -5.5)'),
    (3, 'MULTILINESTRING((-6.5 -6.5,-3.5 -1.5,0.5 -4.5),(0.5 -4.5,4.5 2.5,6.5 -5.5),(-4.5 2.5,3.5 -6))'),
    (4, 'POLYGON((-5.5 -4.5,2.5 -5.5,5.5 -0.5,0.5 4.5,-4.5 1.5,-5.5 -4.5),(-2.5 -2.5,-0.5 -2.5,0 -0.5,-2.5 0,-2.5 -2.5))'),
    (5, 'MULTIPOLYGON(((-5.5 -4.5,2.5 -5.5,5.5 -0.5,0.5 4.5,-4.5 1.5,-5.5 -4.5)),((3.5 2.5,6.5 2.5,6.5 4.5,3.5 2.5)))');

DROP TABLE IF EXISTS tiles;
CREATE TABLE tiles (zoom Int64, x Int64, y Int64, margin Float64) ENGINE = Memory;
INSERT INTO tiles VALUES (0, 0, 0, 0), (1, 0, 1, 0), (1, 1, 0, 0.25), (2, 3, 1, -0.25), (3, 0, 7, 0), (5, 17, 30, 0.1), (0, 0, 0, 3);

SELECT 'tileEnvelope', k, count(), countIf(asText(tileEnvelope(zoom, x, y, geometryScale(g, s, s), margin)) != asText(geometryScale(tileEnvelope(zoom, x, y, g, margin), s, s)))
FROM shapes, scales, tiles GROUP BY k ORDER BY k DESC;

SELECT 'chaikinSmoothing', k, count(), countIf(asText(chaikinSmoothing(geometryScale(g, s, s), n)) != asText(geometryScale(chaikinSmoothing(g, n), s, s)))
FROM shapes, scales, (SELECT arrayJoin([1, 2, 5]) AS n) GROUP BY k ORDER BY k DESC;

DROP TABLE IF EXISTS matrices;
CREATE TABLE matrices (a Float64, b Float64, d Float64, e Float64, xoff Float64, yoff Float64) ENGINE = Memory;
INSERT INTO matrices VALUES (1, 2, 3, 4, 5, 6), (1, 1, -1, 1, -6, 6), (0.5, -2, 1.5, 0.25, -3, 2), (0, 0, 0, 0, -3, 2), (-1, -1, 1, -1, 6.5, 6.5);

SELECT 'geometryAffine', k, count(), countIf(asText(geometryAffine(geometryScale(g, s, s), a, b, d, e, xoff * s, yoff * s)) != asText(geometryScale(geometryAffine(g, a, b, d, e, xoff, yoff), s, s)))
FROM shapes, scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'geometryTransScale', k, count(), countIf(asText(geometryTransScale(geometryScale(g, s, s), xoff * s, yoff * s, a, e)) != asText(geometryScale(geometryTransScale(g, xoff, yoff, a, e), s, s)))
FROM shapes, scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'geometryRotate', k, count(), countIf(asText(geometryRotate(geometryScale(g, s, s), a + b, xoff * s, yoff * s)) != asText(geometryScale(geometryRotate(g, a + b, xoff, yoff), s, s))),
    countIf(asText(geometryRotate(geometryScale(g, s, s), a + b, (xoff * s, yoff * s)::Point)) != asText(geometryScale(geometryRotate(g, a + b, (xoff, yoff)::Point), s, s)))
FROM shapes, scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'geometryScale', k, count(), countIf(asText(geometryScale(geometryScale(g, s, s), (a, e)::Point, (xoff * s, yoff * s)::Point)) != asText(geometryScale(geometryScale(g, (a, e)::Point, (xoff, yoff)::Point), s, s)))
FROM shapes, scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'snapToGrid', k, count(), countIf(asText(snapToGrid(geometryScale(g, s, s), xoff * s, yoff * s, 0.75 * s, 1.25 * s)) != asText(geometryScale(snapToGrid(g, xoff, yoff, 0.75, 1.25), s, s)))
FROM shapes, scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'squareGridCell', k, count(), countIf(asText(squareGridCell(2 * s, toInt64(a + b), toInt64(e), (xoff * s, yoff * s)::Point)) != asText(geometryScale(squareGridCell(2, toInt64(a + b), toInt64(e), (xoff, yoff)::Point), s, s)))
FROM scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'hexagonGridCell', k, count(), countIf(asText(hexagonGridCell(2 * s, toInt64(a + b), toInt64(e), (xoff * s, yoff * s)::Point)) != asText(geometryScale(hexagonGridCell(2, toInt64(a + b), toInt64(e), (xoff, yoff)::Point), s, s)))
FROM scales, matrices GROUP BY k ORDER BY k DESC;

SELECT 'squareGrid', k, count(), countIf(arrayMap(cell -> asText(cell), squareGrid(size * s, geometryScale(g, s, s))) != arrayMap(cell -> asText(geometryScale(cell, s, s)), squareGrid(size, g)))
FROM shapes, scales, (SELECT arrayJoin([2, 5, 6]) AS size) GROUP BY k ORDER BY k DESC;

SELECT 'hexagonGrid', k, count(), countIf(arrayMap(cell -> asText(cell), hexagonGrid(size * s, geometryScale(g, s, s))) != arrayMap(cell -> asText(geometryScale(cell, s, s)), hexagonGrid(size, g)))
FROM shapes, scales, (SELECT arrayJoin([2, 5, 6]) AS size) GROUP BY k ORDER BY k DESC;

DROP TABLE matrices;
DROP TABLE tiles;
DROP TABLE shapes;
DROP TABLE scales;
