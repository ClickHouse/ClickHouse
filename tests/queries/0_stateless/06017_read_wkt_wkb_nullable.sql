-- `readWKT` and `readWKB` return a NULL `Geometry` for a NULL argument instead of parsing an empty string.
-- https://github.com/ClickHouse/ClickHouse/issues/136908

SELECT readWKT(NULL) AS g, toTypeName(g);
SELECT readWKT(CAST(NULL AS Nullable(String))) AS g, toTypeName(g);
SELECT readWKT(materialize(CAST(NULL AS Nullable(String)))) AS g, toTypeName(g);
SELECT readWKT(s) AS g, variantType(g), toTypeName(g) FROM (SELECT arrayJoin(['POINT(1 2)', NULL, 'LINESTRING(0 0,1 1)']) AS s);
SELECT readWKT(toLowCardinality(s)) AS g, variantType(g) FROM (SELECT arrayJoin(['POINT(1 2)', NULL]) AS s);
SELECT readWKT(nullIf(s, 'not wkt')) AS g, variantType(g) FROM (SELECT arrayJoin(['POINT(1 2)', 'not wkt']) AS s);
SELECT readWKT(CAST('POINT(1 2)' AS Dynamic)) AS g, toTypeName(g);
SELECT readWKT(CAST(NULL AS Dynamic)) AS g, toTypeName(g);
SELECT readWKT('not wkt'); -- { serverError BAD_ARGUMENTS }

SELECT readWKB(NULL) AS g, toTypeName(g);
SELECT readWKB(CAST(NULL AS Nullable(String))) AS g, toTypeName(g);
SELECT readWKB(materialize(CAST(NULL AS Nullable(String)))) AS g, toTypeName(g);
SELECT readWKB(s) AS g, variantType(g), toTypeName(g) FROM (SELECT arrayJoin([unhex('0101000000000000000000F03F0000000000000040'), NULL]) AS s);
SELECT readWKB(toLowCardinality(s)) AS g, variantType(g) FROM (SELECT arrayJoin([unhex('0101000000000000000000F03F0000000000000040'), NULL]) AS s);
SELECT readWKB(nullIf(s, 'not wkb')) AS g, variantType(g) FROM (SELECT arrayJoin([unhex('0101000000000000000000F03F0000000000000040'), 'not wkb']) AS s);
SELECT readWKB(CAST(unhex('0101000000000000000000F03F0000000000000040') AS Dynamic)) AS g, toTypeName(g);
SELECT readWKB(CAST(NULL AS Dynamic)) AS g, toTypeName(g);
SELECT readWKB('not wkb'); -- { serverError BAD_ARGUMENTS }
