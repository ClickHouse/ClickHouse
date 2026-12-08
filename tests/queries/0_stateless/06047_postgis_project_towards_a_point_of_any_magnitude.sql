-- `projectCartesian` with a target point takes the direction from the difference of the two points and the square
-- of its length. For points that are far from each other or close to each other for `Float64`, or at the two ends
-- of its range, these steps are not numbers (or lose their digits) while the result is a number.
-- It returned the target itself, or an empty point.

SELECT 'large and small coordinates';
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e200 4e200)', 5e200));
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e200 4e200)', -2.5e200));
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e-200 4e-200)', 5e-200));
SELECT asText(projectCartesian('POINT(1e-320 0)', 'POINT(1e-320 1e-320)', 1e-320));

SELECT 'the two ends of the range';
SELECT asText(projectCartesian('POINT(-1e308 -1e308)', 'POINT(1e308 0.5e308)', 1e307));
SELECT asText(projectCartesian('POINT(-1 -1)', 'POINT(1 0.5)', 0.1));
SELECT asText(projectCartesian('POINT(-1.5e308 -1e308)', 'POINT(1.5e308 0.5e308)', -1e308), 6);
SELECT asText(projectCartesian('POINT(-1.5 -1)', 'POINT(1.5 0.5)', -1), 6);

SELECT 'a distance of another magnitude';
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e-300 4e-300)', 5e300));
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(1e-320 1e-320)', 1), 6);
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e300 4e300)', 5e-300));
SELECT asText(projectCartesian('POINT(-3e100 -4e100)', 'POINT(0 0)', 5e-300));
SELECT asText(projectCartesian('POINT(-3e100 -4e100)', 'POINT(0 0)', -5e-320));
SELECT asText(projectCartesian('POINT(-3e100 -4e100)', 'POINT(0 0)', 0));

SELECT 'equal points';
SELECT asText(projectCartesian('POINT(3e300 4)', 'POINT(3e300 4)', 5e300));
SELECT asText(projectCartesian('POINT(3e-300 4)', 'POINT(3e-300 4)', 5));

SELECT 'a coordinate beyond the range is infinite';
SELECT asText(projectCartesian('POINT(-1e308 -1e308)', 'POINT(1e308 0.5e308)', 1e308));
SELECT asText(projectCartesian('POINT(1e308 1e308)', 'POINT(1.5e308 1.5e308)', 1e308));
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3e200 4e200)', inf));
SELECT asText(projectCartesian('POINT(0 0)', 'POINT(3 4)', inf));

-- A multiplication by a power of two changes no digit, so the result for the points and the distance in another
-- unit is the result multiplied by that power: for every unit from 2^-960 to 2^1021.
SELECT 'the units';
CREATE TEMPORARY TABLE pairs (a String, b String, d Float64) ENGINE = Memory;
INSERT INTO pairs VALUES
    ('POINT(-3 -4)', 'POINT(3 4.5)', 2.5), ('POINT(-3 -4)', 'POINT(3 4.5)', -2.5), ('POINT(5.5 6.25)', 'POINT(6.5 4.5)', -1.75),
    ('POINT(5.5 6.25)', 'POINT(5.500000000000001 6.25)', 0.75), ('POINT(0 0)', 'POINT(1 0)', 3), ('POINT(1 2)', 'POINT(1 2)', 3),
    ('POINT(-6.5 6.5)', 'POINT(6.5 -6.5)', 0.125), ('POINT(6.5 6.5)', 'POINT(6.25 6.5)', -7.5);

SELECT count(), countIf(asBinary(projectCartesian(geometryScale(a, s, s), geometryScale(b, s, s), d * s))
    != asBinary(geometryScale(projectCartesian(a, b, d), s, s)))
FROM pairs, (SELECT reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 960 + number), 52)) AS s FROM numbers(1982)) AS units;

-- The same with an azimuth.
SELECT countIf(asBinary(projectCartesian(geometryScale(a, s, s), d * s, 1.25))
    != asBinary(geometryScale(projectCartesian(a, d, 1.25), s, s)))
FROM pairs, (SELECT reinterpretAsFloat64(bitShiftLeft(toUInt64(1023 - 960 + number), 52)) AS s FROM numbers(1982)) AS units;

-- An azimuth of very many turns is reduced before it is converted to degrees: it must not overflow to infinity.
WITH toFloat64('1e307') AS a
SELECT asText(projectSpheroid('POINT(0 0)', 1000, a)) = asText(projectSpheroid('POINT(0 0)', 1000, atan2(sin(a), cos(a)))),
    asText(projectSpheroid('POINT(0 0)', 1000, -a)) = asText(projectSpheroid('POINT(0 0)', 1000, atan2(sin(-a), cos(-a)))),
    asText(projectSpheroid('POINT(0 0)', 1000, 1e308)) != 'POINT EMPTY';
