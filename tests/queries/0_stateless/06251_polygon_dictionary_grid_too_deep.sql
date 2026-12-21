-- A polygon dictionary whose grid would divide deeper than the thread stack allows fails to load instead of crashing the server.
-- The two squares touch only at the point (1, 1), so the cells around it never have fewer than two intersecting polygons.

DROP DICTIONARY IF EXISTS dict_each;
DROP DICTIONARY IF EXISTS dict_cell;
DROP DICTIONARY IF EXISTS dict_default;
DROP TABLE IF EXISTS polygons;

CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons VALUES ([[[(0, 0), (1, 0), (1, 1), (0, 1)]]], 'a'), ([[[(1, 1), (2, 1), (2, 2), (1, 2)]]], 'b');

CREATE DICTIONARY dict_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_default (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH());

SYSTEM RELOAD DICTIONARY dict_each; -- { serverError TOO_DEEP_RECURSION }
SYSTEM RELOAD DICTIONARY dict_cell; -- { serverError TOO_DEEP_RECURSION }

SELECT dictGet('dict_default', 'name', (0.5, 0.5)), dictGet('dict_default', 'name', (1.5, 1.5)), dictGetOrDefault('dict_default', 'name', (0.5, 1.5), 'none');

DROP DICTIONARY dict_each;
DROP DICTIONARY dict_cell;
DROP DICTIONARY dict_default;
DROP TABLE polygons;
