-- Missing points must not become `(0,0)` when the extra coordinates are dropped.
SELECT readWKTPoint('POINT Z ()'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('POINT ZM ( )'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTMultiPoint('MULTIPOINT Z ((1 2 3),())'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('MULTIPOINT ZM (( ),(1 2 3 4))'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTLineString('LINESTRING Z (1 2 3,,4 5 6)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('LINESTRING ZM (1 2 3 4, ,5 6 7 8)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKTLineString('LINESTRING ZM (,1 2 3 4)'); -- { serverError CANNOT_PARSE_TEXT }
SELECT readWKT('MULTILINESTRING Z ((,1 2 3))'); -- { serverError CANNOT_PARSE_TEXT }

-- Empty lists and explicit zero coordinates are valid.
SELECT readWKTLineString('LINESTRING Z EMPTY'), readWKT('LINESTRING Z EMPTY');
SELECT readWKTMultiPoint('MULTIPOINT ZM ()'), readWKT('MULTIPOINT ZM ()');
SELECT readWKTMultiLineString('MULTILINESTRING Z (())'), readWKT('MULTILINESTRING Z (())');
SELECT readWKTPoint('POINT Z (0 0 1)'), readWKT('POINT ZM (0 0 1 2)');
