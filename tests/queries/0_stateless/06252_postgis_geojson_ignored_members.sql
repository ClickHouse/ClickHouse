-- The members of a GeoJSON object that are not of a geometry are skipped: arrays and objects of any depth,
-- with strings that have brackets and escaped quotes in them, before and after the members of the geometry.
SELECT ST_AsText(geometryFromGeoJSON('{"ignored":[1,[2,{"a":"]}[\\"","b":[]}],3],"x":{"b":[[{}]]},"type":"Point","coordinates":[1,2]}'));
SELECT ST_AsText(geometryFromGeoJSON('{"type":"Point","o":{},"e":[],"coordinates":[3,4],"z":[[1],[2]],"s":"]"}'));
SELECT ST_AsText(geometryFromGeoJSON('{"properties":{"name":"a}b","tags":["[","{"]},"type":"LineString","coordinates":[[0,0],[1,1]]}'));

-- A number of megabytes in an ignored array is skipped as well.
SELECT ST_AsText(geometryFromGeoJSON(concat('{"ignored":[', repeat(repeat('1', 1000), 3000), ',[', repeat(repeat('2', 1000), 3000), ']],"type":"Point","coordinates":[5,6]}')));
