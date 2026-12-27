-- The grid index of a polygon dictionary takes at most 64 times the memory of its polygons: a grid that would take more
-- is built with the deepest smaller MAX_DEPTH that fits, gives the same answers, and the server logs the depth it used.

DROP DICTIONARY IF EXISTS two_cell;
DROP DICTIONARY IF EXISTS two_each;
DROP DICTIONARY IF EXISTS two_simple;
DROP DICTIONARY IF EXISTS row_cell;
DROP DICTIONARY IF EXISTS row_each;
DROP DICTIONARY IF EXISTS row_simple;
DROP DICTIONARY IF EXISTS stars_cell;
DROP DICTIONARY IF EXISTS stars_simple;
DROP TABLE IF EXISTS two_squares;
DROP TABLE IF EXISTS row_squares;
DROP TABLE IF EXISTS stars;
DROP TABLE IF EXISTS sizes;

-- Along the shared edge every cell crosses both squares, so without the budget each level takes about 4 times more memory.
CREATE TABLE two_squares (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO two_squares VALUES ([[[(0, 0), (1, 0), (1, 1), (0, 1)]]], 'a'), ([[[(1, 0), (2, 0), (2, 1), (1, 1)]]], 'b');

CREATE DICTIONARY two_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'two_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL(MAX_DEPTH 8));
CREATE DICTIONARY two_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'two_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH(MAX_DEPTH 8));
CREATE DICTIONARY two_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'two_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

SYSTEM RELOAD DICTIONARY two_cell;
SYSTEM RELOAD DICTIONARY two_each;
SYSTEM RELOAD DICTIONARY two_simple;

SELECT name, bytes_allocated < 1000000 FROM system.dictionaries WHERE database = currentDatabase() AND name IN ('two_cell', 'two_each') ORDER BY name;

SELECT dictGet('two_cell', 'name', (0.5, 0.5)), dictGet('two_cell', 'name', (1.5, 0.5)), dictGetOrDefault('two_cell', 'name', (2.5, 0.5), 'none');
SELECT dictGet('two_each', 'name', (0.5, 0.5)), dictGet('two_each', 'name', (1.5, 0.5)), dictGetOrDefault('two_each', 'name', (2.5, 0.5), 'none');

SELECT
    countIf(simple = 'a'), countIf(simple = 'b'), countIf(simple = 'none'),
    countIf(dictGetOrDefault('two_cell', 'name', p, 'none') != simple),
    countIf(dictGetOrDefault('two_each', 'name', p, 'none') != simple)
FROM
(
    SELECT p, dictGetOrDefault('two_simple', 'name', p, 'none') AS simple
    FROM (SELECT ((number % 100 + 0.5) / 40 - 0.25, (intDiv(number, 100) + 0.5) / 80 - 0.125) AS p FROM numbers(10000))
);

-- 100 squares in a row with the default MAX_DEPTH 5.
CREATE TABLE row_squares (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO row_squares
SELECT [[[(toFloat64(number), 0.), (toFloat64(number + 1), 0.), (toFloat64(number + 1), 1.), (toFloat64(number), 1.)]]], concat('s', toString(number))
FROM numbers(100);

CREATE DICTIONARY row_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'row_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());
CREATE DICTIONARY row_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'row_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH());
CREATE DICTIONARY row_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'row_squares' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

SYSTEM RELOAD DICTIONARY row_cell;
SYSTEM RELOAD DICTIONARY row_each;
SYSTEM RELOAD DICTIONARY row_simple;

SELECT name, bytes_allocated < 4000000 FROM system.dictionaries WHERE database = currentDatabase() AND name IN ('row_cell', 'row_each') ORDER BY name;

SELECT
    uniqExact(simple), countIf(simple = 'none'),
    countIf(dictGetOrDefault('row_cell', 'name', p, 'none') != simple),
    countIf(dictGetOrDefault('row_each', 'name', p, 'none') != simple)
FROM
(
    SELECT p, dictGetOrDefault('row_simple', 'name', p, 'none') AS simple
    FROM (SELECT ((number % 1000 + 0.5) / 10, (intDiv(number, 1000) + 0.5) / 8 - 0.125) AS p FROM numbers(10000))
);

-- Every load builds the same grid.
CREATE TABLE sizes (bytes UInt64) ENGINE = Memory;
INSERT INTO sizes SELECT bytes_allocated FROM system.dictionaries WHERE database = currentDatabase() AND name = 'row_cell';
SYSTEM RELOAD DICTIONARY row_cell;
INSERT INTO sizes SELECT bytes_allocated FROM system.dictionaries WHERE database = currentDatabase() AND name = 'row_cell';
SYSTEM RELOAD DICTIONARY row_cell;
INSERT INTO sizes SELECT bytes_allocated FROM system.dictionaries WHERE database = currentDatabase() AND name = 'row_cell';
SELECT count(), uniqExact(bytes) FROM sizes;

-- Two stars with long thin spikes: already a grid whose root is divided takes more than the budget, so the grid is a single cell.
CREATE TABLE stars (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
-- ast_fuzzer_runs = 0: the Stress test's fuzzer can change these rows into polygons whose grid takes minutes to build,
-- and this version cannot stop a dictionary load.
INSERT INTO stars SETTINGS ast_fuzzer_runs = 0
SELECT [[arrayMap(k -> (if(k % 2 = 0, 1000., 1.) * cos(2 * pi() * k / 10000), if(k % 2 = 0, 1000., 1.) * sin(2 * pi() * k / 10000)), range(10000))]], 'a';
INSERT INTO stars SETTINGS ast_fuzzer_runs = 0
SELECT [[arrayMap(k -> (if(k % 2 = 0, 500., 0.5) * cos(2 * pi() * (k + 0.5) / 10000), if(k % 2 = 0, 500., 0.5) * sin(2 * pi() * (k + 0.5) / 10000)), range(10000))]], 'b';

CREATE DICTIONARY stars_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'stars' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());
CREATE DICTIONARY stars_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'stars' DB currentDatabase())) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

SYSTEM RELOAD DICTIONARY stars_cell;
SYSTEM RELOAD DICTIONARY stars_simple;

SELECT countIf(simple != 'none') > 0, countIf(dictGetOrDefault('stars_cell', 'name', p, 'none') != simple)
FROM
(
    SELECT p, dictGetOrDefault('stars_simple', 'name', p, 'none') AS simple
    FROM (SELECT ((number % 40) * 50 - 975 + 0.5, intDiv(number, 40) * 80 - 975 + 0.5) AS p FROM numbers(1000))
);
SELECT
    dictGet('stars_cell', 'name', (0., 0.)) = dictGet('stars_simple', 'name', (0., 0.)),
    dictGetOrDefault('stars_cell', 'name', (999., 999.), 'none'), dictGetOrDefault('stars_simple', 'name', (999., 999.), 'none');

SYSTEM FLUSH LOGS text_log;
SELECT DISTINCT extract(message, '\\.(\\w+) ') AS dictionary, extract(message, 'with MAX_DEPTH \\d+ instead of \\d+') AS depth
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND logger_name = 'PolygonDictionary' AND message LIKE concat('The grid index of ', currentDatabase(), '.%')
ORDER BY dictionary;

DROP DICTIONARY two_cell;
DROP DICTIONARY two_each;
DROP DICTIONARY two_simple;
DROP DICTIONARY row_cell;
DROP DICTIONARY row_each;
DROP DICTIONARY row_simple;
DROP DICTIONARY stars_cell;
DROP DICTIONARY stars_simple;
DROP TABLE two_squares;
DROP TABLE row_squares;
DROP TABLE stars;
DROP TABLE sizes;
