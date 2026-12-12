-- A relative path of SVG rounds the coordinates by a multiplication by ten to the power of the digits before it takes
-- their differences. The product is not a number for a coordinate at the end of the range of `Float64`, and for every
-- coordinate if the power itself is not a number: the path had `Infinity` and `NaN` in place of coordinates that are
-- numbers.

SELECT 'a product beyond the range';
SELECT asSVG('LINESTRING(0 0,1e300 1e300)', 1);
SELECT asSVG('LINESTRING(1e300 0, 2e300 1)', 1);
SELECT asSVG('POLYGON((1e300 0, 2e300 1, 0 5, 1e300 0))', 1);
SELECT asSVG('LINESTRING(1e290 2, 3e290 4)', 1, 20);
SELECT asSVG('LINESTRING(1e308 -1e308, 1.5e308 -1.5e308, 0 0.25)', 1, 1);

SELECT 'a power beyond the range';
SELECT asSVG('LINESTRING(0 0,1 1)', 1, 309);
SELECT asSVG('LINESTRING(1.5 2, 3 4)', 1, 400);
SELECT asSVG('LINESTRING(1e-320 0, 3e-320 1)', 1, 309);
SELECT asSVG('MULTIPOINT((0 0), (1.005 2.675))', 1, 1000);

SELECT 'the usual coordinates are rounded as before';
SELECT asSVG('LINESTRING(0 0, 1.005 2.675, -0.5 0.125)', 1, 2);
SELECT asSVG('LINESTRING(0 0, 1.005 2.675, -0.5 0.125)', 1, 0);
SELECT asSVG('LINESTRING(1e-320 0, 3e-320 1)', 1, 308);
SELECT asSVG('LINESTRING(1.5 2, 3 4)', 1, 300);

-- A move between points at the two ends of the range is not a number either: it is two moves, a half of it each.
SELECT 'a move beyond the range';
SELECT asSVG('LINESTRING(1e308 -1e308, -1e308 1e308)', 1, 3);
SELECT asSVG('LINESTRING(1e308 -1e308, -1e308 1e308)', 0, 3);
SELECT asSVG('LINESTRING(1e308 -1e308, -1e308 1e308, 1.5e308 0.25)', 1);
SELECT asSVG('POLYGON((1.7e308 1.7e308, -1.7e308 1.7e308, -1.7e308 -1.7e308, 1.7e308 -1.7e308, 1.7e308 1.7e308))', 1);
SELECT asSVG('MULTILINESTRING((1e308 0, -1e308 0), (0 -1.5e308, 0 1.5e308, 5 5))', 1, 2);

-- No path of finite coordinates has what is not a number: for every number of digits, coordinates of every magnitude.
SELECT 'every number of digits';
SELECT count(), countIf(match(asSVG([(-1.5 * p, 1.25 * p), (1.75 * p, -1.5 * p), (0.5 * p, 0.25 * p), (-1.75 * p, -1.75 * p)]::LineString, 1, digits), 'Inf|NaN'))
FROM (SELECT number AS digits FROM numbers(1001)) AS all_digits,
    (SELECT exp10(arrayJoin([-320, -308, -300, -100, -15, -1, 0, 1, 15, 100, 290, 293, 300, 307, 308])) AS p) AS magnitudes;

SELECT 'coordinates that are not numbers are written as they are';
SELECT asSVG([(0., 0.), (inf, 1.), (2., 2.)]::LineString, 1);
SELECT asSVG([(0., 0.), (nan, 1.), (2., 2.)]::LineString, 1);

-- An encoded polyline has whole numbers of ten to the power of the precision. With a power that is not a number
-- no coordinate could be written (the message was that the coordinate 0 is too large), and every coordinate was
-- read as zero.
SELECT 'the precision of an encoded polyline';
SELECT asEncodedPolyline('LINESTRING(0 0, 1 1)', 309); -- { serverError BAD_ARGUMENTS }
SELECT asEncodedPolyline('LINESTRING(0 0, 0 0)', 1000); -- { serverError BAD_ARGUMENTS }
SELECT asText(lineFromEncodedPolyline('_p~iF~ps|U_ulLnnqC', 309)); -- { serverError BAD_ARGUMENTS }
SELECT asEncodedPolyline('LINESTRING(0 0, 1e-300 1e-300)', 308);
SELECT asEncodedPolyline('LINESTRING(0 0, 0 0)', 308);
SELECT asText(lineFromEncodedPolyline('_p~iF~ps|U_ulLnnqC', 308));
SELECT asEncodedPolyline('LINESTRING(0 0, 1 1)', 308); -- { serverError BAD_ARGUMENTS }
SELECT asEncodedPolyline('LINESTRING(-120.2 38.5,-120.95 40.7,-126.453 43.252)', -1);
