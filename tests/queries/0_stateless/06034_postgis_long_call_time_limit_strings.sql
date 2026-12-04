-- A string argument can be hundreds of megabytes long, and a reader that goes through it without a look at
-- the query runs for seconds after the query is cancelled or its time limit is exceeded: a character of a GeoHash
-- halves a box five times, a member of a geometry without points is a few bytes of TWKB or a comma of WKT.
-- So the readers count their steps, and the calls below end soon after the time limit of the query.
-- (The long loops over geometries are in the tests `06018_postgis_long_call_time_limit`
-- and `06033_postgis_long_call_time_limit_searches`.)

CREATE TABLE strings ENGINE = Memory AS
SELECT
    repeat(repeat('0', 1000), 64000) AS geohash,
    concat(unhex('050080A0C21E'), repeat(repeat(unhex('00'), 1000), 64000)) AS twkb,
    concat('LINESTRING(', repeat(repeat(',', 1000), 64000), ')') AS wkt;

SELECT pointFromGeoHash(geohash) FROM strings SETTINGS max_execution_time = 0.1; -- { serverError TIMEOUT_EXCEEDED }
SELECT ST_AsText(geometryFromGeoHash(geohash)) FROM strings SETTINGS max_execution_time = 0.1; -- { serverError TIMEOUT_EXCEEDED }
SELECT box2dFromGeoHash(geohash) FROM strings SETTINGS max_execution_time = 0.1; -- { serverError TIMEOUT_EXCEEDED }

-- A multi-line of 64 million lines without points.
SELECT ST_NPoints(geometryFromTWKB(twkb)) FROM strings SETTINGS max_execution_time = 0.1; -- { serverError TIMEOUT_EXCEEDED }

-- Every comma is a point without coordinates for the readers of `readWKT*`.
SELECT length(readWKTLineString(wkt)) FROM strings SETTINGS max_execution_time = 0.1; -- { serverError TIMEOUT_EXCEEDED }

-- The precision is a limit of the characters that are read: the rest of the hash is not looked at.
SELECT pointFromGeoHash(geohash, 1) FROM strings;

DROP TABLE strings;

-- The strings that are parameters and not data have limits of their length: a format of `asLatLonText` has the one
-- of PostGIS, and the definition of a coordinate reference system has one that no definition is near to.
SELECT length(asLatLonText('POINT(1 2)', concat('D', repeat('x', 1023))));
SELECT asLatLonText('POINT(1 2)', concat('D', repeat('x', 1024))); -- { serverError BAD_ARGUMENTS }
SELECT asLatLonText('POINT(1 2)', materialize(repeat(repeat('D ', 1000), 1000))); -- { serverError BAD_ARGUMENTS }

SELECT ST_AsText(geometryTransform('POINT(1 2)', 4326, concat('+proj=merc +datum=WGS84', repeat(' ', 4073))), 3);
SELECT geometryTransform('POINT(1 2)', 4326, concat('+proj=merc +datum=WGS84', repeat(' ', 4074))); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(1 2)', concat('+proj=longlat +datum=WGS84', repeat(' ', 4071)), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(1 2)', 4326, materialize(repeat(repeat('+a=6378137 ', 1000), 1000))); -- { serverError BAD_ARGUMENTS }
SELECT ST_Transform(ST_SetSRID('POINT(1 2)', 4326), materialize(repeat(repeat('+a=6378137 ', 1000), 1000))); -- { serverError BAD_ARGUMENTS }

-- The functions work as before after the calls that were stopped.
SELECT pointFromGeoHash('u09tvw0f'), ST_AsText(geometryFromGeoHash('u0'));
SELECT ST_AsText(geometryFromTWKB(asTWKB('MULTILINESTRING((0 0,1 1),(2 2,3 3))')));
SELECT readWKTLineString('LINESTRING(0 0,1 1,,2 2)');
SELECT asLatLonText('POINT(-73.9857 40.7484)', 'D.DDDD degrees C');
SELECT ST_AsText(geometryTransform('POINT(1 2)', 4326, '+proj=merc +datum=WGS84'), 3);
