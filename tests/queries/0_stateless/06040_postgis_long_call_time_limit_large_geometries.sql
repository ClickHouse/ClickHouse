-- One geometry can have tens of millions of points. A pass over them is tenths of a second, and a call makes
-- a few passes: the argument is converted, the result is calculated, the result is written to its column.
-- A call that looks at the query only between the passes, or not at all, runs for seconds after the time limit
-- of the query: `asHEXEWKB` of a line of 50 million points ran for 2.8 seconds after a limit of 0.1 second.
-- So every pass over the points or over the parts of a geometry looks at the query.
--
-- How long a call runs after the limit is not what a test can check. What it checks is that a call can be stopped
-- in the middle of a pass: the limit is reached while the argument is converted or while the function works on it,
-- the exception is thrown from there, and the functions work as before after that.
-- (The loops that are longer than linear are in the tests `06018_postgis_long_call_time_limit`,
-- `06033_postgis_long_call_time_limit_searches` and `06034_postgis_long_call_time_limit_strings`.)

CREATE TABLE geometries ENGINE = Memory AS
SELECT
    arrayMap(i -> (toFloat64(i % 360 - 180), toFloat64(i % 170 - 85)), range(6000000))::LineString AS line,
    arrayMap(i -> [(toFloat64(i % 1000), toFloat64(intDiv(i, 1000))), (i % 1000 + 0.5, intDiv(i, 1000) + 0.5), (i % 1000 + 0.5, toFloat64(intDiv(i, 1000)))],
        range(1000000))::MultiLineString AS lines;

-- The writers.
SELECT length(asHEXEWKB(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asEncodedPolyline(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asBinary(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asTWKB(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asText(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asGeoJSON(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(asBinary(lines)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }

-- The functions that return the geometry with other coordinates or in another order.
SELECT nPoints(geometryTranslate(line, 1, 2)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryReverse(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryNormalize(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(removeRepeatedPoints(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(snapToGrid(line, 2)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryTransform(line, 4326, 3857)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryReverse(lines)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryNormalize(lines)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }

-- The measures, the accessors and the hulls.
SELECT lengthSpheroid(line) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT centroidCartesian(line) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(convexHullCartesian(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(dumpPoints(line)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT lengthCartesian(lines) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT numGeometries(lineMerge(lines)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(geometryDump(lines)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }

-- The same points as a ring and as a set of points.
SELECT areaSpherical(line::Ring) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(forcePolygonCW(line::Ring)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT nPoints(geometryNormalize(line::MultiPoint)) FROM geometries SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }

DROP TABLE geometries;

-- The functions work as before after the calls that were stopped.
SELECT asHEXEWKB([(1., 2.), (3., 4.)]::LineString), asEncodedPolyline([(1., 2.), (3., 4.)]::LineString);
SELECT hex(asBinary([(1., 2.), (3., 4.)]::LineString)), hex(asTWKB([(1., 2.), (3., 4.)]::LineString));
SELECT asText([(1., 2.), (3., 4.)]::LineString), asGeoJSON([(1., 2.), (3., 4.)]::LineString);
SELECT hex(asBinary([[(1., 2.), (3., 4.)], [(5., 6.), (7., 8.)]]::MultiLineString));
SELECT geometryTranslate([(1., 2.), (3., 4.)]::LineString, 1, 2), geometryReverse([(1., 2.), (3., 4.)]::LineString);
SELECT geometryNormalize([(3., 4.), (1., 2.)]::LineString), removeRepeatedPoints([(1., 2.), (1., 2.), (3., 4.)]::LineString);
SELECT snapToGrid([(1.2, 2.9), (3.1, 4.4)]::LineString, 2), asText(geometryTransform([(1., 2.), (3., 4.)]::LineString, 4326, 3857), 3);
SELECT geometryReverse([[(1., 2.), (3., 4.)], [(5., 6.), (7., 8.)]]::MultiLineString), geometryNormalize([[(1., 2.), (3., 4.)], [(5., 6.), (7., 8.)]]::MultiLineString);
SELECT round(lengthSpheroid([(1., 2.), (3., 4.)]::LineString), 3), centroidCartesian([(0., 0.), (2., 0.)]::LineString);
SELECT convexHullCartesian([(0., 0.), (2., 0.), (1., 1.), (1., 3.)]::LineString), dumpPoints([(1., 2.), (3., 4.)]::LineString);
SELECT lengthCartesian([[(0., 0.), (3., 4.)], [(3., 4.), (3., 6.)]]::MultiLineString), asText(lineMerge([[(0., 0.), (3., 4.)], [(3., 4.), (3., 6.)]]::MultiLineString));
SELECT geometryDump([[(0., 0.), (3., 4.)], [(3., 4.), (3., 6.)]]::MultiLineString);
SELECT round(areaSpherical([(0., 0.), (0., 1.), (1., 1.), (1., 0.)]::Ring), 9), forcePolygonCW([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]::Ring);
SELECT geometryNormalize([(1., 2.), (3., 4.), (0., 5.)]::MultiPoint);
