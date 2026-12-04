-- Subnormal coordinates are read, so the output of wkt can be read back.
SELECT readWKTPoint(wkt((5e-324, 1.)));
SELECT readWKTPoint(wkt((1e-310, 1.)));
SELECT readWKTPoint('POINT(-2.5e-320 1)');
SELECT readWKTPoint('POINT(3e-324 -2.2250738585072e-308)');
SELECT readWKT('POINT(2.5e-320 1)');
SELECT readWKTLineString('LINESTRING(1e-310 0, 1 4.9e-324)');
SELECT readWKTMultiLineString('MULTILINESTRING((1e-310 0, 1 1))');
SELECT readWKTRing('POLYGON((0 0, 1e-310 0, 1 1, 0 0))');
SELECT readWKTPolygon('POLYGON((0 0, 1e-310 0, 1 1, 0 0))');
SELECT readWKTMultiPolygon('MULTIPOLYGON(((0 0, 1e-310 0, 1 1, 0 0)))');
SELECT readWKTMultiPoint('MULTIPOINT((1e-310 1), (2 1e-320))');

SELECT x, readWKTPoint(wkt((x, -x))) = (x, -x) FROM (SELECT arrayJoin([5e-324, 1e-320, 1e-310, 2.2250738585072e-308, 1e-300]) AS x) ORDER BY x;
SELECT readWKTPoint(materialize('POINT(1e-310 1)'));

-- Numbers that round to zero and numbers too large are still rejected.
SELECT readWKTPoint('POINT(1e-400 1)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT(2e-324 1)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT(1e999 1)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT(0e-400 1)');
SELECT readWKTPoint('POINT(0x1p-1074 1)');
