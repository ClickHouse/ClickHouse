-- An integer argument of a geometry function can be of any integer type. A `UInt64` that is above the range
-- of `Int64` is an error: it is not taken as a negative number (which would be "no precision", "no SRID",
-- "the last one" or another number of segments for these functions).

SELECT ST_NPoints(bufferCartesian('POINT(0 0)', 1, 2)), ST_NPoints(bufferCartesian('POINT(0 0)', 1, toUInt64(2))),
    ST_NPoints(bufferCartesian('POINT(0 0)', 1, materialize(toUInt64(2)))), ST_NPoints(bufferCartesian('POINT(0 0)', 1, toInt8(-1))),
    isNull(ST_GeometryN('MULTIPOINT(0 0,1 1)', 9223372036854775807));
SELECT ST_AsText('POINT(1.23456789 2)', toUInt64(3)), ST_AsEWKT(ST_SetSRID('POINT(0 0)', toUInt64(4326))),
    asText(ST_GeometryN('MULTIPOINT(0 0,1 1)', toUInt64(2))), ST_GeoHash('POINT(1 2)', toUInt64(5));

SELECT bufferCartesian('POINT(0 0)', 1, 9223372036854775808); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bufferCartesian('POINT(0 0)', 1, 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bufferCartesian('POINT(0 0)', 1, materialize(18446744073709551615)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bufferCartesian('POINT(0 0)', 1, toNullable(18446744073709551615)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bufferCartesian('POINT(0 0)', 1, toLowCardinality(18446744073709551615)); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT bufferCartesian('POINT(0 0)', 1, if(number = 0, toUInt64(3), 18446744073709551615)) FROM numbers(2); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ST_AsText('POINT(1.23456789 2)', 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ST_SetSRID('POINT(0 0)', 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ST_GeometryN('MULTIPOINT(0 0,1 1)', 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ST_Subdivide('POLYGON((0 0,10 0,10 10,0 10,0 0))', 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ST_GeoHash('POINT(1 2)', 18446744073709551615); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- A row whose result is NULL because of another argument is not looked at.
SELECT bufferCartesian(CAST(NULL AS Nullable(String)), 1, materialize(18446744073709551615)) IS NULL;
