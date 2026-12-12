-- A `GeometryCollection` in the `GeoJSON` format: reading into the `GeometryCollection` alternative of `Geometry`, and writing.

-- { echoOn }

-- Reading.
SELECT geometry, variantType(geometry), wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"LineString","coordinates":[[0,0],[1,1]]}]},"properties":{}}]}');

-- Members of every type keep their order.
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"MultiPolygon","coordinates":[[[[0,0],[10,0],[10,10],[0,10],[0,0]]],[[[20,20],[30,20],[30,30],[20,20]]]]},{"type":"Point","coordinates":[1,2]},{"type":"MultiPoint","coordinates":[[1,1],[2,2]]},{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]},{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[[2,2],[3,3]]]},{"type":"LineString","coordinates":[[0,0],[1,1]]},{"type":"Point","coordinates":[3,4]}]},"properties":{}}]}');

-- An empty collection.
SELECT geometry, variantType(geometry), wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[]},"properties":{}}]}');

-- Nested collections are flattened.
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"GeometryCollection","geometries":[{"type":"LineString","coordinates":[[0,0],[1,1]]},{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[3,4]}]},{"type":"GeometryCollection","geometries":[]}]},{"type":"Point","coordinates":[5,6]}]},"properties":{}}]}');

-- Several features, with and without collections, and the members in any order.
SELECT id, variantType(geometry), wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[
    {"type":"Feature","id":"a","geometry":{"type":"Point","coordinates":[1,2]},"properties":{}},
    {"type":"Feature","id":"b","geometry":{"geometries":[{"coordinates":[3,4],"type":"Point"}],"type":"GeometryCollection"},"properties":{}},
    {"type":"Feature","id":"c","geometry":null,"properties":{}},
    {"type":"Feature","id":"d","geometry":{"type":"GeometryCollection","geometries":[]},"properties":{}},
    {"type":"Feature","id":"e","geometry":{"type":"GeometryCollection","geometries":[{"type":"LineString","coordinates":[[5,5],[6,6]]},{"type":"Point","coordinates":[7,8]}]},"properties":{}},
    {"type":"Feature","id":"f","geometry":{"type":"LineString","coordinates":[[0,0],[1,1]]},"properties":{}}]}');

-- The setting for the geometries that cannot be represented has no effect for `Geometry`.
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]},"properties":{}}]}') SETTINGS input_format_geojson_unsupported_geometry_handling = 'null';
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]},"properties":{}}]}') SETTINGS input_format_geojson_unsupported_geometry_handling = 'throw';

-- It applies to a `Variant` without the `GeometryCollection` alternative.
SET allow_suspicious_variant_types = 1;
SELECT geometry FROM format(GeoJSON, 'geometry Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon, Ring)', '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT geometry, variantType(geometry) FROM format(GeoJSON, 'geometry Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon, Ring)', '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}]},"properties":{}}]}') SETTINGS input_format_geojson_unsupported_geometry_handling = 'null';

-- A malformed collection is rejected.
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection"},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},{"type":"Point"}]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},null]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Ring","coordinates":[[0,0],[1,1],[0,0]]}]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]}],"coordinates":[1,2]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
-- The validation of the geometries applies to the members: a line of one point.
SELECT geometry FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"LineString","coordinates":[[0,0]]}]},"properties":{}}]}'); -- { serverError INCORRECT_DATA }
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"LineString","coordinates":[[0,0]]}]},"properties":{}}]}') SETTINGS format_geojson_validate_geometry = 0;
-- The nesting depth is limited by the limit for JSON.
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":' || repeat('{"type":"GeometryCollection","geometries":[', 20) || '{"type":"Point","coordinates":[1,2]}' || repeat(']}', 20) || ',"properties":{}}]}');
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":' || repeat('{"type":"GeometryCollection","geometries":[', 20) || '{"type":"Point","coordinates":[1,2]}' || repeat(']}', 20) || ',"properties":{}}]}') SETTINGS input_format_json_max_depth = 10; -- { serverError TOO_DEEP_RECURSION }

-- Writing.
SELECT readWKT('GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))') AS geometry FORMAT GeoJSON;
SELECT readWKTGeometryCollection('GEOMETRYCOLLECTION(MULTIPOINT(1 1,2 2),POLYGON((0 0,10 0,10 10,0 10,0 0)),MULTILINESTRING((0 0,1 1),(2 2,3 3)),MULTIPOLYGON(((0 0,10 0,10 10,0 10,0 0)),((20 20,30 20,30 30,20 20))))') AS geometry FORMAT GeoJSON;
SELECT readWKT('GEOMETRYCOLLECTION EMPTY') AS geometry FORMAT GeoJSON;
SELECT toUInt32(number) AS id, readWKT(['POINT(1 2)', 'GEOMETRYCOLLECTION(POINT(3 4))', 'GEOMETRYCOLLECTION EMPTY', 'LINESTRING(0 0,1 1)'][number + 1]) AS geometry FROM numbers(4) ORDER BY id FORMAT GeoJSON;

-- What is written is read back as the same value.
SELECT wkt(geometry) FROM format(GeoJSON, '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"MultiPoint","coordinates":[[1,1],[2,2]]},{"type":"Polygon","coordinates":[[[0,0],[10,0],[10,10],[0,10],[0,0]]]},{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[[2,2],[3,3]]]},{"type":"MultiPolygon","coordinates":[[[[0,0],[10,0],[10,10],[0,10],[0,0]]],[[[20,20],[30,20],[30,30],[20,20]]]]}]},"properties":{}}]}');
