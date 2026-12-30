-- Tags: no-fasttest
-- no-fasttest: h3 and s2 are not built there

-- The function is not executed on the rows with a NULL argument, their result is an empty array.
-- https://github.com/ClickHouse/ClickHouse/issues/121499

DROP TABLE IF EXISTS cells;
CREATE TABLE cells (id UInt8, cell Nullable(UInt64), edge Nullable(UInt64), s2 Nullable(UInt64)) ENGINE = Memory;
INSERT INTO cells VALUES (1, NULL, NULL, NULL), (2, 599686042433355775, 1248204388774707199, 5765131099823669248), (3, NULL, NULL, NULL), (4, 599405990164561919, 1248204388774707199, 5074766849661468672);

SELECT id, arraySort(h3kRing(cell, 1)) FROM cells ORDER BY id;
SELECT id, arraySort(h3HexRing(cell, 1::UInt16)) FROM cells ORDER BY id;
SELECT id, h3ToChildren(cell, 6) FROM cells ORDER BY id;
SELECT id, h3GetFaces(cell) FROM cells ORDER BY id;
SELECT id, h3GetUnidirectionalEdgesFromHexagon(cell) FROM cells ORDER BY id;
SELECT id, h3Line(cell, cell), h3Line(599686042433355775, cell) FROM cells WHERE id != 4 ORDER BY id;
SELECT id, length(h3ToGeoBoundary(cell)), length(h3GetUnidirectionalEdgeBoundary(edge)) FROM cells ORDER BY id;
SELECT id, s2GetNeighbors(s2) FROM cells ORDER BY id;

SELECT 'NULL in another argument', id, h3kRing(599686042433355775, if(id = 1, NULL, 0)) FROM cells ORDER BY id;
SELECT 'valid value behind the NULL', h3GetFaces(nullIf(materialize(599686042433355775), 599686042433355775));
SELECT 'constant NULL', h3GetFaces(CAST(NULL, 'Nullable(UInt64)')), s2GetNeighbors(CAST(NULL, 'Nullable(UInt64)'));
SELECT 'LowCardinality', id, h3GetFaces(cell::LowCardinality(Nullable(UInt64))) FROM cells ORDER BY id SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT 'WKT', readWKTLineString(arrayJoin([NULL, 'LINESTRING (1 1, 2 2)']));
SELECT 'WKB', readWKBLineString(unhex(arrayJoin([NULL, '010200000001000000000000000000f03f0000000000000000'])));
SELECT 'arithmetic', n, n % [3, 4], intDiv(n, [3, 4]), positiveModulo(n, [3, 4]), intDivOrZero(n::Nullable(Float64), [3.5]) FROM (SELECT arrayJoin([7, NULL, 9]) AS n);
SELECT n, intDivOrZero(n, [8.0]), intDivOrZero(n, materialize([8.0])) FROM (SELECT arrayJoin([7, NULL, 9]) AS n);

SELECT [3, 4] % n FROM (SELECT arrayJoin([7, NULL]) AS n);
SELECT intDiv([3, 4], n) FROM (SELECT arrayJoin([7, NULL]) AS n);
SELECT positiveModulo([3, 4], n) FROM (SELECT arrayJoin([7, NULL]) AS n);
SELECT [30, 40] % nullIf(materialize(7), 7);
SELECT [3, 4]::Array(Decimal(9, 2)) / n, [3, 4] / n::Nullable(Decimal(9, 2)), n / [3, 4]::Array(Decimal(9, 2)) FROM (SELECT arrayJoin([7, NULL]) AS n);

SELECT h3GetFaces(if(id = 1, 0, cell)) FROM cells; -- { serverError INCORRECT_DATA }
SELECT s2GetNeighbors(if(id = 1, 0, s2)) FROM cells; -- { serverError BAD_ARGUMENTS }
SELECT [3, 4] % n FROM (SELECT arrayJoin([0, NULL]) AS n); -- { serverError ILLEGAL_DIVISION }
SELECT [3, 4]::Array(Decimal(9, 2)) / n FROM (SELECT arrayJoin([0, NULL]) AS n); -- { serverError ILLEGAL_DIVISION }

DROP TABLE cells;
