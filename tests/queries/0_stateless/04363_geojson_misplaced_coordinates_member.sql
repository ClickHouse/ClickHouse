-- A 'coordinates' member belongs only to a coordinates-based geometry. On a GeometryCollection it is
-- rejected rather than buffered and ignored, mirroring the rejection of a 'geometries' member on a
-- coordinates-based geometry.

-- A GeometryCollection with a stray 'coordinates' member is rejected, also under the 'null' setting.
SELECT isNull(geometry)
FROM format('GeoJSON', '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,1]}],"coordinates":[+Inf,0]},"properties":{}}]}')
SETTINGS input_format_geojson_unsupported_geometry_handling='null'; -- { serverError INCORRECT_DATA }

-- A valid GeometryCollection without a 'coordinates' member is accepted and stored: the setting does not
-- apply to it, because the Geometry type can hold a GeometryCollection.
SELECT isNull(geometry)
FROM format('GeoJSON', '{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,1]}]},"properties":{}}]}')
SETTINGS input_format_geojson_unsupported_geometry_handling='null';
