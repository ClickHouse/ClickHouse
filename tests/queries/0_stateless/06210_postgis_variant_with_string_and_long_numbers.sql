SELECT '-- A String alternative of a Variant is a geometry for every function';
SELECT asText(v), geometryType(v), ST_SRID(v), numPoints(v)
FROM
(
    SELECT arrayJoin([
        CAST(CAST((1., 2.), 'Point'), 'Variant(Point, String)'),
        CAST('LINESTRING(3 4,5 6)', 'Variant(Point, String)'),
        NULL,
        CAST('SRID=4326;LINESTRING(7 8,9 10)', 'Variant(Point, String)')]) AS v
)
ORDER BY ALL;
SELECT asText(CAST('x', 'Variant(Point, String)')); -- { serverError CANNOT_PARSE_TEXT }

SELECT '-- Long numbers are read as before';
SELECT asText(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["', repeat('0', 10000), '1.5","0.', repeat('0', 5000), '1e5001"]}')));
SELECT asText(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["', repeat('9', 5000), 'e-5000","0.', repeat('1', 5000), '"]}')));
SELECT asText(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["0x', repeat('0', 5000), '1.8p3","-0x1', repeat('0', 5000), 'p-20000"]}')));
SELECT asText(geometryFromGeoJSON(concat('{"type":"Point","coordinates":["0x', repeat('0', 5000), '1.8p3","nan(', repeat('a', 5000), ')"]}')));
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos>', repeat(' ', 5000), repeat('0', 5000), '2 1', repeat('0', 5000), 'e-5000', repeat(' ', 5000), '</gml:pos></gml:Point>')));
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:coordinates>', repeat('0', 5000), '3,4.', repeat('5', 5000), '</gml:coordinates></gml:Point>')));
SELECT asText(geometryFromKML(concat('<Point><coordinates>', repeat(' ', 5000), '0.', repeat('0', 5000), ',5', repeat(' ', 5000), '</coordinates></Point>')));
SELECT asText(geometryFromKML(concat('<Point><coordinates>0.', repeat('0', 5000), '1,5</coordinates></Point>'))); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromWKB(concat('0101000000000000000000F03F0000000000000040', repeat('0', 10000))));
SELECT asText(geometryFromWKB(concat('0101000000000000000000F03F0000000000000040', repeat('0', 10000), 'x0'))); -- { serverError INCORRECT_DATA }
