-- The numbers of `bbox` of `asGeoJSON` and the fields of `asLatLonText` are written in the fixed notation, with as many
-- digits after the decimal point as the query asks for, like `printf` does it with `%.*f` (and PostGIS with it).
-- The library that formats them calculates at most 767 significant digits of a number and writes nothing after them:
-- with 767 digits or more a digit was missing, a number with digits before the point lost as many more as it has
-- there, and the digits of a small number were cut.

SELECT 'the count of the digits after the point';
WITH arrayJoin([0, 1, 9, 400, 401, 458, 459, 766, 767, 768, 1000, 1074]) AS digits,
    arrayJoin(['POINT(1.123456789 2.5)', 'POINT(1e300 -1e300)', 'POINT(5e-324 -2.2250738585072014e-308)']) AS wkt,
    splitByChar(',', extract(asGeoJSON(wkt, digits, 1), '"bbox":\\[([^\\]]*)\\]')) AS numbers
SELECT digits, groupArray(arrayDistinct(arrayMap(x -> if(position(x, '.') = 0, 0, length(x) - position(x, '.')), numbers)))
GROUP BY digits ORDER BY digits;

SELECT 'the digits before the point';
SELECT extract(asGeoJSON('POINT(1e300 0)', 500, 1), '"bbox":\\[([^,]*),')
    = concat('1000000000000000052504760255204420248704468581108159154915854115511802457988908195786371375080447864043704443832883878176942523235360430575644792184786706982848387200926575803737830233794788090059368953234970799945081119038967640880074652742780142494579258788820056842838115669472196386865459400540160.', repeat('0', 500));
SELECT asGeoJSON((1.5, -2.25)::Point, 800, 1)
    = concat('{"type":"Point","bbox":[1.5', repeat('0', 799), ',-2.25', repeat('0', 798), ',1.5', repeat('0', 799), ',-2.25', repeat('0', 798), '],"coordinates":[1.5,-2.25]}');

SELECT 'the digits of the smallest number';
WITH extract(asGeoJSON((5e-324, 0)::Point, 1074, 1), '"bbox":\\[([^,]*),') AS x
SELECT length(x), match(x, '^0\\.0{323}49406564584124654417[0-9]*$'), right(x, 30);
-- One digit less: the half that is not written rounds the last digit to an even one.
WITH extract(asGeoJSON((5e-324, 1.5e-323)::Point, 1073, 1), '"bbox":\\[([^\\]]*)\\]') AS box
SELECT arrayMap(x -> (length(x), right(x, 30)), arraySlice(splitByChar(',', box), 1, 2));
WITH extract(asGeoJSON((exp2(-402), 3 * exp2(-402))::Point, 401, 1), '"bbox":\\[([^\\]]*)\\]') AS box
SELECT arrayMap(x -> (length(x), right(x, 30)), arraySlice(splitByChar(',', box), 1, 2));
WITH extract(asGeoJSON((-exp2(-402), -3 * exp2(-402))::Point, 402, 1), '"bbox":\\[([^\\]]*)\\]') AS box
SELECT arrayMap(x -> (length(x), right(x, 30)), arraySlice(splitByChar(',', box), 1, 2));

SELECT 'a number has no digits after 1074';
SELECT asGeoJSON('POINT(5e-324 -1e300)', 1075, 1) = asGeoJSON('POINT(5e-324 -1e300)', 1074, 1),
    asGeoJSON('POINT(5e-324 -1e300)', 9223372036854775807, 1) = asGeoJSON('POINT(5e-324 -1e300)', 1074, 1),
    asGeoJSON('POINT(5e-324 -1e300)', 1073, 1) = asGeoJSON('POINT(5e-324 -1e300)', 1074, 1);

SELECT 'the usual numbers of digits';
SELECT asGeoJSON('POINT(1.123456789 2.5)', 3, 1);
SELECT asGeoJSON('POINT(1.123456789 2.5)', -5, 1);
SELECT asGeoJSON((0.5, 2.5)::Point, 0, 1), asGeoJSON((0.125, -0.375)::Point, 2, 1);
SELECT asGeoJSON((-0., -1e-300)::Point, 3, 1);
-- The zero with a sign, and a number that is not rounded to zero by 401 digits.
WITH splitByChar(',', extract(asGeoJSON((-0., -1e-300)::Point, 401, 1), '"bbox":\\[([^\\]]*)\\]')) AS numbers
SELECT numbers[1] = concat('-0.', repeat('0', 401)), length(numbers[2]),
    match(numbers[2], '^-0\\.0{299}1000000000000000025059091835[0-9]*$'), right(numbers[2], 30);

-- A number whose digits end before the 400th place is the same with one digit more, and a zero after it:
-- the numbers of three magnitudes, written both ways.
SELECT 'one digit more';
WITH (cityHash64(number) % 1099511627776 - 549755813888) / 1048576 AS x,
    (cityHash64(number, 1) % 1099511627776 - 549755813888) / 1048576 AS y,
    arrayJoin([1., exp2(900), exp2(-300)]) AS unit,
    (x * unit, y * unit)::Point AS point,
    splitByChar(',', extract(asGeoJSON(point, 400, 1), '"bbox":\\[([^\\]]*)\\]')) AS short,
    splitByChar(',', extract(asGeoJSON(point, 401, 1), '"bbox":\\[([^\\]]*)\\]')) AS long
SELECT count(), countIf(arrayMap(s -> concat(s, '0'), short) != long), countIf(length(short) != 4)
FROM numbers(1000);

SELECT 'the degrees, minutes and seconds';
SELECT asLatLonText('POINT(1.123456789 2.5)', concat('D M S.', repeat('S', 800)))
    = concat('2 30 0.', repeat('0', 800), ' 1 7 24.4444404000000403698322770651429891586303710937500000000000', repeat('0', 742));
SELECT asLatLonText('POINT(1.123456789 2.5)', concat('DDDDDDD.', repeat('D', 500)))
    = concat('2.5', repeat('0', 499), ' 1.12345678900000001121384229918476194143295288085937500000', repeat('0', 444));
SELECT asLatLonText('POINT(1.123456789 2.5)', 'DDDDDDD.DD MMMMM SSSS.SSS');
SELECT asLatLonText('POINT(-3.2342342 -2.32498)'), asLatLonText('POINT(-3.2342342 -2.32498)', 'D.DDDD degrees C');
