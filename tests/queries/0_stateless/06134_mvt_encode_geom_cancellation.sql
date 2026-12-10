-- Repairing some polygons takes `MVTEncodeGeom` seconds or minutes for one row; the query time limit stops it in the
-- middle of the repair.

-- A self-intersecting ring with thousands of vertices.
SELECT MVTEncodeGeom([arrayMap(i -> ((cityHash64(i, 1) % 100000) / 10000.0, (cityHash64(i, 2) % 100000) / 10000.0), range(3000))]::Polygon, 10, 512, 511, 65536, 0, false)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- A ring with tens of thousands of local minima on one line.
SELECT MVTEncodeGeom([arrayConcat(arrayMap(i -> (i / 10000.0, 10.0 + i % 2), range(120000)), [(11.9999, 9.0), (0.0, 9.0)])]::Polygon, 0, 0, 0, 10000000, 0, true)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- Many disjoint rings.
SELECT MVTEncodeGeom(arrayMap(y -> [[(-5., y), (-4., y), (-4., y + 0.0001), (-5., y + 0.0001)]], arrayMap(i -> i / 4000. - 30., range(200000)))::MultiPolygon, 0, 0, 0, 2000000000, 0, true)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- A zigzag with many crossings on few lines.
SELECT MVTEncodeGeom([arrayMap(i -> ((cityHash64(i) % 10000000) / 1000000.0, 10.0 + i % 2), range(3000))]::Polygon, 0, 0, 0, 2000000000, 0, true)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- Many overlapping rectangles that share their horizontal edges.
SELECT MVTEncodeGeom(arrayMap(i -> [[(70. - i / 10000., -20.), (100. - i / 10000., -20.), (100. - i / 10000., 20.), (70. - i / 10000., 20.)]], range(200000))::MultiPolygon, 0, 0, 0, 2147483647, 0, true)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
