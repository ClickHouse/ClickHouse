-- Many collinear edges meet at one point of these self-overlapping rings. The polygon overlay must survive that.

-- The Stress test's fuzzer can turn `range(60)` into a million points. The overlay then runs for tens of minutes, and this version cannot stop it.
SET ast_fuzzer_runs = 0;

SELECT 'Cartesian';
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsUnionCartesian(p, p));
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsIntersectionCartesian(p, p));
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsSymDifferenceCartesian(p, p));

SELECT 'Spherical';
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsUnionSpherical(p, p));
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsIntersectionSpherical(p, p));
WITH [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 100. + i, 1. * i)), range(60))]]::MultiPolygon AS p
SELECT length(polygonsSymDifferenceSpherical(p, p));

SELECT 'Constant polygon in pointInPolygon';
WITH arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 1000. + i, 1. * i)), range(400)) AS ring
SELECT countIf(pointInPolygon((number % 7 * 0.2, number * 3.), ring)) FROM numbers(400) SETTINGS validate_polygons = 0 FORMAT Null;

SELECT 'Dictionary';
DROP DICTIONARY IF EXISTS polygons_cell;
DROP TABLE IF EXISTS polygons;

CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons SELECT [[arrayMap(i -> (toFloat64(i % 4 = 3), if(i % 2 = 0, 1000. + i, 1. * i)), range(400))]], 'a';
INSERT INTO polygons VALUES ([[[(-500., -500.), (-500., 2000.), (700., 2000.), (700., -500.)]]], 'b');

CREATE DICTIONARY polygons_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());

SYSTEM RELOAD DICTIONARY polygons_cell;
SELECT dictGet(polygons_cell, 'name', (0.5, 60.));

DROP DICTIONARY polygons_cell;
DROP TABLE polygons;
