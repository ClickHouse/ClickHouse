-- A collection of geometries of different types in the other formats of the functions with the names of PostGIS:
-- GeoJSON, GML, KML, TWKB, SVG and GeoHash. The results are the ones of PostGIS, but a collection inside a collection
-- is replaced by its members.

SELECT '-- GeoJSON';
SELECT ST_AsGeoJSON('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1),POLYGON((0 0,4 0,4 4,0 0),(1 0.5,2 0.5,2 1,1 0.5)))');
SELECT ST_AsGeoJSON('SRID=3857;GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))', 3, 7), ST_AsGeoJSON('GEOMETRYCOLLECTION EMPTY', 2, 1), ST_AsGeoJSON('GEOMETRYCOLLECTION(POINT EMPTY,LINESTRING EMPTY)', 2, 1), ST_AsGeoJSON('GEOMETRYCOLLECTION(POINT EMPTY,POINT(1.25 2.5))', 1, 1);
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"LineString","coordinates":[[0,0],[1,1]]},{"type":"MultiPoint","coordinates":[[3,4],[5,6]]}]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"geometries":[{"type":"Point","coordinates":[1,2,3]},{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[4,5]},{"type":"GeometryCollection","geometries":[]}]}],"type":"geometrycollection","crs":null,"coordinates":[9,9]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[]}')), ST_AsText(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[]}]}')), ST_AsText(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[]},{"type":"Point","coordinates":[1,2]}]}'));
SELECT ST_AsText(ST_GeomFromGeoJSON(ST_AsGeoJSON(g))) = ST_AsText(g) FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1),POLYGON((0 0,4 0,4 4,0 0)))', 'GEOMETRYCOLLECTION(MULTIPOINT((1 2),(3 4)),MULTIPOLYGON(((0 0,4 0,4 4,0 0)),((10 10,11 10,11 11,10 10))))', 'GEOMETRYCOLLECTION EMPTY']) AS g);
SELECT toTypeName(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[]}')), variantType(ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[]}'));
-- What is not a collection.
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection"}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":null}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":{}}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[null]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Point"}]}'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGeoJSON('{"type":"GeometryCollection","geometries":[{"type":"Feature","geometry":{"type":"Point","coordinates":[1,2]}}]}'); -- { serverError BAD_ARGUMENTS }
SELECT ST_GeomFromGeoJSON(concat(repeat('{"type":"GeometryCollection","geometries":[', 20), '{"type":"Point","coordinates":[1,2]}', repeat(']}', 20))); -- { serverError CANNOT_PARSE_TEXT }

SELECT '-- GML';
SELECT ST_AsGML('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))'), ST_AsGML(3, 'SRID=4326;GEOMETRYCOLLECTION(POINT(1 2),POLYGON((0 0,4 0,4 4,0 0)))');
SELECT ST_AsGML('GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 2))'), ST_AsGML('GEOMETRYCOLLECTION EMPTY'), ST_AsGML('GEOMETRYCOLLECTION(POINT EMPTY,LINESTRING EMPTY)');
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiGeometry><gml:geometryMember><gml:Point><gml:pos>1 2</gml:pos></gml:Point></gml:geometryMember><gml:geometryMember><gml:LineString><gml:posList>0 0 1 1</gml:posList></gml:LineString></gml:geometryMember><gml:geometryMember><gml:MultiGeometry><gml:geometryMember><gml:Point><gml:coordinates>3,4</gml:coordinates></gml:Point></gml:geometryMember></gml:MultiGeometry></gml:geometryMember></gml:MultiGeometry>'));
SELECT ST_AsText(ST_GeomFromGML('<gml:MultiGeometry/>')), ST_AsText(ST_GeomFromGML(ST_AsGML('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1),POLYGON((0 0,4 0,4 4,0 0),(1 0.5,2 0.5,2 1,1 0.5)))')));
SELECT ST_GeomFromGML('<gml:MultiGeometry><gml:geometryMember>x</gml:geometryMember></gml:MultiGeometry>'); -- { serverError CANNOT_PARSE_TEXT }
SELECT ST_GeomFromGML(concat(repeat('<gml:MultiGeometry><gml:geometryMember>', 130), '<gml:Point><gml:pos>1 2</gml:pos></gml:Point>', repeat('</gml:geometryMember></gml:MultiGeometry>', 130))); -- { serverError TOO_DEEP_RECURSION }

SELECT '-- KML: a MultiGeometry is the geometries of every type together; there is no element to write a collection';
SELECT ST_AsText(ST_GeomFromKML('<MultiGeometry><LineString><coordinates>0,0 1,1</coordinates></LineString><Point><coordinates>1,2</coordinates></Point><Point><coordinates>3,4</coordinates></Point></MultiGeometry>')), ST_AsText(ST_GeomFromKML('<MultiGeometry></MultiGeometry>'));
SELECT ST_AsKML('GEOMETRYCOLLECTION EMPTY'), ST_AsKML('GEOMETRYCOLLECTION(POINT EMPTY)');
SELECT ST_AsKML('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))'); -- { serverError BAD_ARGUMENTS }

SELECT '-- TWKB';
SELECT hex(ST_AsTWKB('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(5 5,7 8))')), hex(ST_AsTWKB('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(5 5,7 8))', 0, 0, 0, true, true)), hex(ST_AsTWKB('GEOMETRYCOLLECTION EMPTY')), hex(ST_AsTWKB('GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 2))'));
SELECT ST_AsText(ST_GeomFromTWKB(unhex('070002010002040200020A0A0406'))), ST_AsText(ST_GeomFromTWKB(unhex('07031A020C040C020103060200040002040203090A040A06020A0A0406'))), ST_AsText(ST_GeomFromTWKB(unhex('0710'))), ST_AsText(ST_GeomFromTWKB(unhex('07000241009C01900301000608')));
SELECT ST_AsText(ST_GeomFromTWKB(ST_AsTWKB(g, 2)), 2) = ST_AsText(g, 2) FROM (SELECT arrayJoin(['GEOMETRYCOLLECTION(POINT(1.25 2.5),LINESTRING(0 0,1.75 1),POLYGON((0 0,4 0,4 4,0 0),(1 0.5,2 0.5,2 1,1 0.5)))', 'GEOMETRYCOLLECTION(MULTIPOINT((1 2),(3 4)),MULTILINESTRING((0 0,1 1),(5 5,6 7)))']) AS g);
-- Data that ends too early, a number of members that the data has no place for, a member with other coordinates.
SELECT ST_GeomFromTWKB(unhex('0700020100')); -- { serverError INCORRECT_DATA }
SELECT ST_GeomFromTWKB(unhex('0700FFFFFFFF0F01000204')); -- { serverError INCORRECT_DATA }
SELECT ST_GeomFromTWKB(unhex('07000101080100020406')); -- { serverError INCORRECT_DATA }
SELECT ST_GeomFromTWKB(unhex(concat(repeat('070001', 200), '01000204'))); -- { serverError TOO_DEEP_RECURSION }

SELECT '-- SVG and GeoHash';
SELECT ST_AsSVG('GEOMETRYCOLLECTION(POINT EMPTY,POINT(1 2),LINESTRING(0 0,1 1),MULTIPOINT(1 2,3 4))', 1), ST_AsSVG('GEOMETRYCOLLECTION(POINT(1 2),POLYGON((0 0,4 0,4 4,0 0)))'), ST_AsSVG('GEOMETRYCOLLECTION EMPTY');
SELECT ST_GeoHash('GEOMETRYCOLLECTION(POINT(-126 48),POINT(-125.9 48.1))', 10), ST_GeoHash('GEOMETRYCOLLECTION(POINT(-126 48),LINESTRING(-125.9 48.1,-125.8 48.2))'), ST_GeoHash('GEOMETRYCOLLECTION EMPTY');
-- The functions of one line or one point do not take a collection, as in PostGIS.
SELECT ST_AsEncodedPolyline('GEOMETRYCOLLECTION(LINESTRING(0 0,1 1))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT ST_AsLatLonText('GEOMETRYCOLLECTION(POINT(1 2))'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
