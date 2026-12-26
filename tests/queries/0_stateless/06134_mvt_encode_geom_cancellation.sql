-- Repairing some polygons takes `MVTEncodeGeom` seconds for one row; the query time limit stops it in the middle of
-- the repair.

-- A self-intersecting ring with thousands of vertices.
SELECT MVTEncodeGeom([arrayMap(i -> ((cityHash64(i, 1) % 100000) / 10000.0, (cityHash64(i, 2) % 100000) / 10000.0), range(3000))]::Polygon, 10, 512, 511, 65536, 0, false)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }

-- A zigzag with many crossings on few lines.
SELECT MVTEncodeGeom([arrayMap(i -> ((cityHash64(i) % 10000000) / 1000000.0, 10.0 + i % 2), range(3000))]::Polygon, 0, 0, 0, 2000000000, 0, true)
SETTINGS max_execution_time = 1; -- { serverError TIMEOUT_EXCEEDED }
