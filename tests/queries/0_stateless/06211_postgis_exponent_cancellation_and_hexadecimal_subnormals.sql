-- The exponent of a coordinate that is written as a string is combined with the length of the mantissa before it is saturated.
SELECT '-- Exponent cancellation';
SELECT pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["0x1', repeat('0', 250000), 'p-1000000",0]}')));
SELECT pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["1', repeat('0', 1000000), '0e-1000001",0]}')));
SELECT pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["0.', repeat('0', 1000000), '15e1000001",0]}')));
SELECT pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["1e', repeat('0', 100000), '2",0]}')));

-- A hexadecimal coordinate is rounded once, also when it is subnormal.
SELECT '-- Hexadecimal subnormals';
SELECT
    reinterpretAsUInt64(pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["', n, '",0]}')))) AS bits,
    equalsCartesian(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["', n, '",0]}')), 'POINT(0 0)') AS is_zero
FROM (SELECT arrayJoin(['0x80000000000001p-1130', '0x280000000000001p-1130', '0x8p-1078', '0x18p-1079', '0x28p-1079', '0x1p-1074', '0x1p-1076']) AS n);

SELECT '-- Ordinary hexadecimal numbers';
SELECT pointX(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["', n, '",0]}')))
FROM (SELECT arrayJoin(['0x1.8p3', '-0x10', '0x1.fffffffffffffp1023', '0x1.fffffffffffff8p1023', '0x1p1024', '0x1.0000000000000800000000001p0']) AS n);
