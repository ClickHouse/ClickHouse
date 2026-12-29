-- A polygon dictionary with a huge MAX_DEPTH loads and answers as POLYGON_SIMPLE: its grid does not divide a cell that
-- single precision cannot divide, so the depth stays small whatever MAX_DEPTH is.
-- The two squares touch only at the point (1, 1), so the cells around it never have fewer than two intersecting polygons.

DROP DICTIONARY IF EXISTS dict_each;
DROP DICTIONARY IF EXISTS dict_cell;
DROP DICTIONARY IF EXISTS dict_default;
DROP DICTIONARY IF EXISTS dict_simple;
DROP DICTIONARY IF EXISTS dict_far_each;
DROP DICTIONARY IF EXISTS dict_far_cell;
DROP DICTIONARY IF EXISTS dict_far_simple;
DROP TABLE IF EXISTS polygons;
DROP TABLE IF EXISTS polygons_far;

CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons VALUES ([[[(0, 0), (1, 0), (1, 1), (0, 1)]]], 'a'), ([[[(1, 1), (2, 1), (2, 2), (1, 2)]]], 'b');

CREATE DICTIONARY dict_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_default (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH());

CREATE DICTIONARY dict_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

SYSTEM RELOAD DICTIONARY dict_each;
SYSTEM RELOAD DICTIONARY dict_cell;

SELECT dictGet('dict_default', 'name', (0.5, 0.5)), dictGet('dict_default', 'name', (1.5, 1.5)), dictGetOrDefault('dict_default', 'name', (0.5, 1.5), 'none');

SELECT 'dict_each', arrayMap(p -> dictGetOrDefault('dict_each', 'name', p, 'none'), [(0.5, 0.5), (1.5, 1.5), (0.5, 1.5), (0.9999, 0.9999), (1.0001, 1.0001), (0.9999, 1.0001)]);
SELECT 'dict_cell', arrayMap(p -> dictGetOrDefault('dict_cell', 'name', p, 'none'), [(0.5, 0.5), (1.5, 1.5), (0.5, 1.5), (0.9999, 0.9999), (1.0001, 1.0001), (0.9999, 1.0001)]);

SELECT
    countIf(dictGetOrDefault('dict_each', 'name', p, 'none') != simple),
    countIf(dictGetOrDefault('dict_cell', 'name', p, 'none') != simple)
FROM
(
    SELECT p, dictGetOrDefault('dict_simple', 'name', p, 'none') AS simple
    FROM (SELECT (0.9 + (number % 200) / 1000 + 0.00025, 0.9 + intDiv(number, 200) / 1000 + 0.00025) AS p FROM numbers(40000))
);

-- A far square with many points makes the memory budget large, so the depth around (1, 1) is bounded only by single precision.
CREATE TABLE polygons_far (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons_far SELECT * FROM polygons;
INSERT INTO polygons_far SELECT [[arrayConcat(
    arrayMap(k -> (100 + k / 2000, 100.), range(2000)), arrayMap(k -> (101., 100 + k / 2000), range(2000)),
    arrayMap(k -> (101 - k / 2000, 101.), range(2000)), arrayMap(k -> (100., 101 - k / 2000), range(2000)))]], 'c';

CREATE DICTIONARY dict_far_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons_far' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_far_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons_far' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL(MAX_DEPTH 1000000));

CREATE DICTIONARY dict_far_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons_far' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

SYSTEM RELOAD DICTIONARY dict_far_each;
SYSTEM RELOAD DICTIONARY dict_far_cell;

SELECT 'dict_far_each', arrayMap(p -> dictGetOrDefault('dict_far_each', 'name', p, 'none'), [(0.5, 0.5), (1.5, 1.5), (0.5, 1.5), (0.9999, 0.9999), (1.0001, 1.0001), (0.9999, 1.0001), (100.5, 100.5)]);
SELECT 'dict_far_cell', arrayMap(p -> dictGetOrDefault('dict_far_cell', 'name', p, 'none'), [(0.5, 0.5), (1.5, 1.5), (0.5, 1.5), (0.9999, 0.9999), (1.0001, 1.0001), (0.9999, 1.0001), (100.5, 100.5)]);

SELECT
    countIf(dictGetOrDefault('dict_far_each', 'name', p, 'none') != simple),
    countIf(dictGetOrDefault('dict_far_cell', 'name', p, 'none') != simple)
FROM
(
    SELECT p, dictGetOrDefault('dict_far_simple', 'name', p, 'none') AS simple
    FROM (SELECT (0.9 + (number % 200) / 1000 + 0.00025, 0.9 + intDiv(number, 200) / 1000 + 0.00025) AS p FROM numbers(40000))
);

DROP DICTIONARY dict_each;
DROP DICTIONARY dict_cell;
DROP DICTIONARY dict_default;
DROP DICTIONARY dict_simple;
DROP DICTIONARY dict_far_each;
DROP DICTIONARY dict_far_cell;
DROP DICTIONARY dict_far_simple;
DROP TABLE polygons;
DROP TABLE polygons_far;
