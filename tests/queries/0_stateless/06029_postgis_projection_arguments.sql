-- `geometryTransform` (`ST_Transform`): the coordinates of a geometry in another coordinate reference system.
-- A continuation of the test `06006_postgis_projection`.

-- The queries of ClickHouse only: the data types, arguments that are not constants, NULLs, errors.
-- The reference is calculated by the same code outside of ClickHouse.

-- The form with three arguments: the result has the data type of the argument, for every overload.
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857)), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857)), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857)), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857)), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857)), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857)), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:4326', 2154)), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 'EPSG:4326', 2154)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);

-- A String and a value of Geometry give Geometry.
SELECT toTypeName(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857)), asText(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('POINT(2.3522 48.8566)'), 4326, 3857)), asText(geometryTransform(readWKT('POINT(2.3522 48.8566)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;POINT(2.3522 48.8566)', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;POINT(2.3522 48.8566)', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('POINT(2.3522 48.8566)'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('POINT(2.3522 48.8566)'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 4326, 3857)), asText(geometryTransform('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 4326, 3857)), asText(geometryTransform('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857)), asText(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 4326, 3857)), asText(geometryTransform('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 4326, 3857)), asText(geometryTransform('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857)), asText(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 4326, 3857)), asText(geometryTransform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 3035), 3);

-- The empty values of the geometry data types, and the geometries that WKT of PostGIS cannot hold.
SELECT toTypeName(geometryTransform(CAST((nan, nan) AS Point), 4326, 3857)), asText(geometryTransform(CAST((nan, nan) AS Point), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiPoint), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiPoint), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS LineString), 4326, 3857)), asText(geometryTransform(CAST([] AS LineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiLineString), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiLineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS Polygon), 4326, 3857)), asText(geometryTransform(CAST([] AS Polygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiPolygon), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiPolygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2.3522, 48.8566)] AS LineString), 4326, 3857)), asText(geometryTransform(CAST([(2.3522, 48.8566)] AS LineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[], [(2.3522, 48.8566)], [(2.3522, 48.8566), (13.405, 52.52)]] AS MultiLineString), 4326, 3857)), asText(geometryTransform(CAST([[], [(2.3522, 48.8566)], [(2.3522, 48.8566), (13.405, 52.52)]] AS MultiLineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[(2, 48), (3, 48), (3, 49), (2, 49)], [(2.2, 48.2), (2.8, 48.8)]] AS Polygon), 4326, 3857)), asText(geometryTransform(CAST([[(2, 48), (3, 48), (3, 49), (2, 49)], [(2.2, 48.2), (2.8, 48.8)]] AS Polygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[[(2, 48), (3, 48), (3, 49)]], [], [[(13, 52), (14, 52), (14, 53), (13, 52)]]] AS MultiPolygon), 4326, 3857)), asText(geometryTransform(CAST([[[(2, 48), (3, 48), (3, 49)]], [], [[(13, 52), (14, 52), (14, 53), (13, 52)]]] AS MultiPolygon), 4326, 3857), 3);

-- The types of the results of the forms.
SELECT toTypeName(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857)), toTypeName(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857)), toTypeName(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84')), toTypeName(geometryTransform(setSRID(CAST((2.3522, 48.8566) AS Point), 4326), 3857));
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), CAST(4326 AS Nullable(Int64)), 3857)), toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, CAST('EPSG:3857' AS Nullable(String)))), toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), materialize(4326), materialize('EPSG:3857')));

-- The result of the form with an SRID is a String with EWKB in hexadecimal digits: the byte order, the type with the flag of an SRID, the SRID.
SELECT substring(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857), 1, 18);
SELECT substring(geometryTransform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52)', 2154), 1, 26), length(geometryTransform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52)', 2154));

-- The form with three arguments returns a geometry without an SRID (PostGIS sets the SRID of an integer `to`), and takes an integer `from` (PostGIS does not).
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', 3857), 3);
SELECT srid(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', 3857));
SELECT srid(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 4326, 3857));
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3);
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84'), 3);
SELECT asText(geometryTransform('POINT(-0.1276 51.5072)', 4326, 27700), 3);
SELECT asText(geometryTransform('POINT(530043.195 180358.209)', 27700, 2154), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, 4326));
SELECT asText(geometryTransform(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3857, 4326), 9);
SELECT asText(geometryTransform(geometryTransform(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857), 3857, 32631), 32631, 4326), 9);

-- Spaces around a definition are not a mistake (they are for PostGIS).
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', '  +proj=merc +datum=WGS84  '), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', ' EPSG:4326 ', 3857), 3);

-- An SRID is an integer of any type.
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', toUInt16(4326), toInt32(3857)), 3);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', toUInt64(2154)), 3);

-- Geometries that are not constants.
SELECT asText(geometryTransform(arrayJoin(['POINT(2.3522 48.8566)', 'MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(2.3522 48.8566)']), 4326, 3857), 3);
SELECT asText(geometryTransform(readWKT(arrayJoin(['POINT(2.3522 48.8566)', 'MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'])), 'EPSG:4326', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT asText(geometryTransform(readWKTPoint(arrayJoin(['POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 'POINT(13.405 52.52)', 'POINT(0 0)'])), 4326, 32631), 3);
SELECT toTypeName(geometryTransform(readWKTPoint(arrayJoin(['POINT(2.3522 48.8566)'])), 4326, 32631));
SELECT asText(geometryTransform(readWKTLineString(arrayJoin(['LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'LINESTRING(2 48,3 49)'])), 4326, 2154), 3);
SELECT asEWKT(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), 32631), 3);
SELECT asEWKT(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), '+proj=longlat +datum=WGS84'), 9);
SELECT srid(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), 3035));

-- Systems that are not constants: the transformation of the previous row is not used for another system.
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin([3857, 32631, 2154, 3857, 3857, 32631, 27700, 3035, 3395, 2154, 3857])), 3);
SELECT asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, arrayJoin([3857, 3395, 3857, 3395, 3857, 3395])), 3);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin([3857, 3395, 3857, 32631, 3395, 3857]), 4326), 9);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84']), 4326), 9);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84']), 'EPSG:4326'), 9);
SELECT asText(geometryTransform(t.3, t.1, t.2), 6) FROM (SELECT arrayJoin([(4326, 3857, 'POINT(2.3522 48.8566)'), (3857, 4326, 'POINT(261845.706 6250564.35)'), (4326, 3857, 'POINT(-0.1276 51.5072)'), (4326, 32631, 'POINT(2.3522 48.8566)'), (32631, 2154, 'POINT(448251.8 5411932.7)'), (4326, 3857, 'POINT(2.3522 48.8566)'), (2154, 4326, 'POINT(652469.023 6862035.259)')]) AS t);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', arrayJoin([3857, 32631, 2154, 3857, 3857, 32631, 27700, 3035, 3395, 2154, 3857])), 3);
SELECT asText(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform(geometryTransform(materialize('POINT(2.3522 48.8566)'), 4326, 3857), 3857, 4326), 9) FROM numbers(3);
SELECT asText(geometryTransform(materialize('POINT(2.3522 48.8566)'), materialize(4326), materialize(3857)), 3);

-- NULL arguments.
SELECT asText(geometryTransform(CAST(NULL AS Nullable(String)), 4326, 3857));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(Int64)), 3857));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, CAST(NULL AS Nullable(Int64))));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, CAST(NULL AS Nullable(String))));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', NULL));
SELECT asText(geometryTransform(CAST(NULL AS Nullable(String)), 3857));
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', CAST(NULL AS Nullable(Int64)));
SELECT asText(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))));
SELECT asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), CAST(NULL AS Nullable(Int64)), 3857));
SELECT asText(geometryTransform(if(number = 1, NULL, 'POINT(2.3522 48.8566)'), 4326, 3857), 3) FROM numbers(3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', if(number = 1, NULL, 4326), 3857), 3) FROM numbers(3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, if(number = 1, NULL, 'EPSG:3857')), 3) FROM numbers(3);
SELECT asEWKT(geometryTransform(if(number = 1, NULL, 'SRID=4326;POINT(2.3522 48.8566)'), 3857), 3) FROM numbers(3);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', if(number = 1, NULL, 3857)), 3) FROM numbers(3);

-- A system that is not known, and a definition that is wrong.
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 99999, 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 0); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, -1); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 9223372036854775807); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT EMPTY', 4326, 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST([] AS LineString), 99999, 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=99999;POINT(2.3522 48.8566)', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 0); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'EPSG:99999', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'ESRI:99999', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'IGNF:LAMB93', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, ''); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 'WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=nosuch +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84 +nosuch=1'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +ellps=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=utm +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=utm +zone=61 +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +a=abc'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=tmerc +datum=WGS84 +approx'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84 +nadgrids=ntf_r93.gsb'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', '+proj=longlat +ellps=clrk80ign +nadgrids=ntf_r93.gsb', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=pipeline +step +proj=merc'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]]]'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', '+proj=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin([3857, 99999])); -- { serverError BAD_ARGUMENTS }

-- The forms with two arguments need a geometry with an SRID.
SELECT geometryTransform('POINT(2.3522 48.8566)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT EMPTY', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 48.8566) AS Point), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(readWKT('POINT(2.3522 48.8566)'), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(readWKT('POINT(2.3522 48.8566)'), 'EPSG:3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 'EPSG:3857'), 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=0;POINT(2.3522 48.8566)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(setSRID('POINT(2.3522 48.8566)', 0), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'POINT(2.3522 48.8566)']), 3857); -- { serverError BAD_ARGUMENTS }

-- A point that a projection cannot show.
SELECT geometryTransform('POINT(2.3522 95)', 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 -95)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('LINESTRING(2.3522 48.8566,2.3522 95)', 4326, 32631); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 91) AS Point), 4326, 2154); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(-170 -45)', 4326, '+proj=gnom +lat_0=45 +lon_0=10 +R=6371000'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(-170 -45)', 4326, '+proj=ortho +lat_0=45 +lon_0=10 +R=6371000'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(1e7 1e7)', '+proj=ortho +lat_0=45 +lon_0=10 +R=6371000', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(arrayJoin(['POINT(2.3522 48.8566)', 'POINT(2.3522 95)']), 4326, 3857); -- { serverError BAD_ARGUMENTS }

-- The arguments that the functions of geometries do not take.
SELECT geometryTransform(CAST((inf, 48.8566) AS Point), 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST([(2.3522, 48.8566), (nan, 0)] AS LineString), 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('GEOMETRYCOLLECTION(POINT(2.3522 48.8566))', 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;CIRCULARSTRING(0 0,1 1,2 0)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('not a geometry', 4326, 3857); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryTransform('SRID=4326;POINT(2.3522)', 3857); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryTransform('0101000020E6100000', 3857); -- { serverError INCORRECT_DATA }
SELECT geometryTransform('POINT(2.3522 48.8566)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 3857, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326.5, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 3857.0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 2.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857.0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, [3857]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', toDate('2020-01-01'), 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform(1, 4326, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform(4326, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
