-- The 2D reader ignored repeated `M` tags. Keep that syntax for complete XY pairs.
SELECT readWKTPoint(s), readWKT(s)
FROM
(
    SELECT arrayJoin(['POINT M M (1 2)', 'point\tm M m(0x1p2 +5)', 'POINT M (6 7 99)']) AS s
);

SELECT readWKTLineString('LINESTRING M M (1 2,3 4)'), readWKT('LINESTRING M M (1 2,3 4)');
SELECT readWKTLineString('LINESTRING M M EMPTY'), readWKT('LINESTRING M EMPTY M');
SELECT readWKTMultiPoint('MULTIPOINT M m ((1 2),(3 4))'), readWKT('MULTIPOINT M M ()');
SELECT readWKTMultiLineString('MULTILINESTRING M M ((),(1 2,3 4))');

-- Do not fill missing coordinates with zeros or interpret a repeated tag as a measure.
SELECT readWKTPoint('POINT M M (1)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT M M (1 2bad)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT M M ()'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT M M EMPTY'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTPoint('POINT M M (1 2 9)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTLineString('LINESTRING M M (1 2 9,3 4 9)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('LINESTRING M M (1 2 3 4)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('LINESTRING M M (1 2, ,3 4)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('LINESTRING M M EMPTY (1 2)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTMultiPoint('MULTIPOINT M M ((1 2),( ))'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT M MZ (1 2 3 4)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT M M Z (1 2 3)'); -- { serverError CANNOT_PARSE_TEXT }
