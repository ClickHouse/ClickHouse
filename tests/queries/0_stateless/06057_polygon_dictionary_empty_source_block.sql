-- The first block of `numbers(2)` below has no rows after `ARRAY JOIN`. Each polygon must still get the attributes of
-- its own row, including the last one.

CREATE DICTIONARY dict_polygon (key Array(Tuple(Float64, Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT p.1 AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON());

CREATE DICTIONARY dict_simple (key Array(Tuple(Float64, Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT p.1 AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON_SIMPLE());

CREATE DICTIONARY dict_index_each (key Array(Tuple(Float64, Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT p.1 AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON_INDEX_EACH());

CREATE DICTIONARY dict_index_cell (key Array(Tuple(Float64, Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT p.1 AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());

CREATE DICTIONARY dict_multi (key Array(Array(Array(Tuple(Float64, Float64)))), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT [[p.1]] AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON());

CREATE DICTIONARY dict_arrays (key Array(Array(Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT arrayMap(q -> [q.1, q.2], p.1) AS key, p.2 AS name FROM numbers(2) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p
        SETTINGS max_block_size = 1'))
    LIFETIME(0) LAYOUT(POLYGON());

-- The source returns only a block without rows.
CREATE DICTIONARY dict_empty (key Array(Tuple(Float64, Float64)), name String) PRIMARY KEY key
    SOURCE(CLICKHOUSE(QUERY 'SELECT p.1 AS key, p.2 AS name FROM numbers(1) ARRAY JOIN arrayFilter(x -> number = 1, [
        ([(0, 0), (1, 0), (0, 1)], ''first''),
        ([(1, 1), (2, 1), (2, 2)], ''second''),
        ([(10, 10), (11, 10), (11, 11), (10, 11)], ''last'')]::Array(Tuple(Array(Tuple(Float64, Float64)), String))) AS p'))
    LIFETIME(0) LAYOUT(POLYGON_INDEX_CELL());

SELECT
    x, y,
    dictGetOrDefault('dict_polygon', 'name', (x, y), '-'),
    dictGetOrDefault('dict_simple', 'name', (x, y), '-'),
    dictGetOrDefault('dict_index_each', 'name', (x, y), '-'),
    dictGetOrDefault('dict_index_cell', 'name', (x, y), '-'),
    dictGetOrDefault('dict_multi', 'name', (x, y), '-'),
    dictGetOrDefault('dict_arrays', 'name', (x, y), '-'),
    dictGetOrDefault('dict_empty', 'name', (x, y), '-')
FROM values('x Float64, y Float64', (0.2, 0.2), (1.8, 1.2), (5, 5), (10.5, 10.5))
ORDER BY x, y;
