-- Empty multipolygons and polygons without rings in the key of a polygon dictionary must not shift the rows after them.

CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons VALUES
    ([], 'empty_first'),
    ([[[(0, 0), (1, 0), (1, 1), (0, 1)]]], 'a'),
    ([], 'empty'),
    ([[]], 'no_rings'),
    ([[[(10, 10), (11, 10), (11, 11), (10, 11)]], []], 'b'),
    ([[[(20, 20), (23, 20), (23, 23), (20, 23)], [(21, 21), (22, 21), (22, 22), (21, 22)]]], 'c'),
    ([[[(30, 30), (31, 30), (31, 31), (30, 31)]]], 'd');

CREATE TABLE polygons_arrays (key Array(Array(Array(Array(Float64)))), name String) ENGINE = Memory;
INSERT INTO polygons_arrays SELECT arrayMap(p -> arrayMap(r -> arrayMap(q -> [q.1, q.2], r), p), key), name FROM polygons;

CREATE DICTIONARY dict_polygon (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LIFETIME(0) LAYOUT(POLYGON());
CREATE DICTIONARY dict_simple (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LIFETIME(0) LAYOUT(POLYGON_SIMPLE());
CREATE DICTIONARY dict_index_each (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH());
CREATE DICTIONARY dict_index_cell (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'polygons')) LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());
CREATE DICTIONARY dict_arrays (key Array(Array(Array(Array(Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(TABLE 'polygons_arrays')) LIFETIME(0) LAYOUT(POLYGON());

-- Two source blocks, [a, empty] and [b]: the empty row ends the first block.
CREATE DICTIONARY dict_blocks (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT arrayElement(CAST([[[[(0, 0), (1, 0), (1, 1), (0, 1)]]], [], [[[(10, 10), (11, 10), (11, 11), (10, 11)]]]]
        AS Array(Array(Array(Array(Tuple(Float64, Float64)))))), number + 1) AS key,
        arrayElement([''a'', ''empty'', ''b''], number + 1) AS name FROM numbers(3) SETTINGS max_block_size = 2'))
    LIFETIME(0) LAYOUT(POLYGON());

SELECT x, y,
    dictGetOrDefault('dict_polygon', 'name', (x, y), '-'), dictGetOrDefault('dict_simple', 'name', (x, y), '-'),
    dictGetOrDefault('dict_index_each', 'name', (x, y), '-'), dictGetOrDefault('dict_index_cell', 'name', (x, y), '-'),
    dictGetOrDefault('dict_arrays', 'name', (x, y), '-'), dictGetOrDefault('dict_blocks', 'name', (x, y), '-')
FROM values('x Float64, y Float64', (0.5, 0.5), (5, 5), (10.5, 10.5), (20.5, 20.5), (21.5, 21.5), (30.5, 30.5))
ORDER BY x, y;
