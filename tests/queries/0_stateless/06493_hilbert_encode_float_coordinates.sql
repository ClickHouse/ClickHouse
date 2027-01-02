-- `hilbertEncode` of two floating-point coordinates scales each one to `UInt32` within a bounding box
-- (by default the longitude and latitude of the whole world) and encodes them as two unsigned integers.

SELECT 'default box';
SELECT hilbertEncode(-0.1276, 51.5072);
SELECT hilbertEncode(-180., -90.), hilbertEncode(180., 90.), hilbertEncode(0., 0.);

-- The same as the manual conversion, for every value inside the box.
SELECT count(), countIf(hilbertEncode(x, y) = hilbertEncode(toUInt32((x + 180) / 360 * 4294967295), toUInt32((y + 90) / 180 * 4294967295)))
FROM (SELECT number / 100000 * 360 - 180 AS x, number / 100000 * 180 - 90 AS y FROM numbers(100001));

SELECT 'argument kinds';
SELECT hilbertEncode(toFloat32(10.5), toFloat32(-20.25)) = hilbertEncode(10.5, -20.25);
SELECT hilbertEncode(toFloat32(10.5), -20.25) = hilbertEncode(10.5, -20.25);
SELECT hilbertEncode(materialize(1.5), 2.5) = hilbertEncode(1.5, 2.5), hilbertEncode(1.5, materialize(2.5)) = hilbertEncode(1.5, 2.5);
SELECT hilbertEncode(toNullable(1.5), 2.5) = hilbertEncode(1.5, 2.5), hilbertEncode(CAST(NULL, 'Nullable(Float64)'), 2.5);
SELECT hilbertEncode(toLowCardinality(1.5), 2.5) = hilbertEncode(1.5, 2.5);

SELECT 'custom box';
SELECT hilbertEncode(5., 2.5, (0, 0, 10, 10)) = hilbertEncode(toUInt32(5 / 10 * 4294967295), toUInt32(2.5 / 10 * 4294967295));
SELECT hilbertEncode(0.25, 0.75, (0., 0., 1., 1.)) = hilbertEncode(toUInt32(0.25 * 4294967295), toUInt32(0.75 * 4294967295));
SELECT hilbertEncode(-180., -90., (-180, -90, 180, 90)) = hilbertEncode(-180., -90.);

SELECT 'clamping';
SELECT hilbertEncode(-500., 500.) = hilbertEncode(-180., 90.), hilbertEncode(inf, -inf) = hilbertEncode(180., -90.);
SELECT hilbertEncode(20., -1., (0, 0, 10, 10)) = hilbertEncode(10., 0., (0, 0, 10, 10));

-- `NaN` goes to the low edge of the box. The function does not throw for it, because it also runs on the values
-- under the NULLs of a `Nullable` argument and inside the branches of `if`.
SELECT 'nan';
SELECT hilbertEncode(nan, 0.) = hilbertEncode(-180., 0.), hilbertEncode(0., nan) = hilbertEncode(0., -90.);
SELECT hilbertEncode(if(isNaN(x), NULL, x), 1.) = hilbertEncode(x, 1.) FROM (SELECT arrayJoin([1.5, nan]) AS x);
SELECT if(isNaN(x), 0, hilbertEncode(x, 1.)) FROM (SELECT arrayJoin([nan]) AS x);

SELECT 'errors';
SELECT hilbertEncode(1., 1., (1, 0, 0, 1)); -- { serverError BAD_ARGUMENTS }
SELECT hilbertEncode(1., 1., (0, 0, 1, 0)); -- { serverError BAD_ARGUMENTS }
SELECT hilbertEncode(1., 1., (0, 0, inf, 1)); -- { serverError BAD_ARGUMENTS }
SELECT hilbertEncode(0., 0., (-1e308, 0, 1e308, 1)); -- { serverError BAD_ARGUMENTS }
SELECT hilbertEncode(toFloat64(number), 1., (1, 0, 0, 1)) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
SELECT hilbertEncode(1., 1., materialize((0, 0, 1, 1))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hilbertEncode(1.5, 2.5, 3.5, 4.5); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }
SELECT hilbertEncode(1.5, 2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT hilbertEncode(1.5, 2.5, 3.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A table sorted by the Hilbert key of float columns. The analysis of space-filling curves in the primary key
-- works on integer coordinates only, so it must not be applied here: both queries return all matching rows.
SELECT 'primary key';
DROP TABLE IF EXISTS points_06493;
CREATE TABLE points_06493 (lon Float64, lat Float64) ENGINE = MergeTree ORDER BY hilbertEncode(lon, lat) SETTINGS index_granularity = 64;
INSERT INTO points_06493 SELECT number % 360 - 180 + 0.5, intDiv(number, 360) % 180 - 90 + 0.5 FROM numbers(64800);
SELECT count() FROM points_06493 WHERE lon BETWEEN 10 AND 20 AND lat BETWEEN 30 AND 40 SETTINGS analyze_index_with_space_filling_curves = 1;
SELECT count() FROM points_06493 WHERE lon BETWEEN 10 AND 20 AND lat BETWEEN 30 AND 40 SETTINGS analyze_index_with_space_filling_curves = 0;
DROP TABLE points_06493;
