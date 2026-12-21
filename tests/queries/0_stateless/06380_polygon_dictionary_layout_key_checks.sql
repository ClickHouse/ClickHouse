-- A polygon dictionary checks its key and its range elements in the dictionary factory, before any
-- source data is read, so every rejection below is reported when the dictionary is loaded.
-- Expected behaviour: docs/reference/statements/create/dictionary/layouts/polygon.mdx
-- ("the key must have one of two types: A simple polygon. It is an array of points. / MultiPolygon.
-- ... Points can be specified as an array or a tuple of their coordinates")
-- and docs/reference/settings/session-settings/dictionary.mdx#dictionary_use_async_executor
-- ("Execute a pipeline for reading dictionary source in several threads. It's supported only by
-- dictionaries with local CLICKHOUSE source").
-- `dictionary_lazy_load = 1` keeps every rejection at `SYSTEM RELOAD DICTIONARY`, whatever the
-- server setting `dictionaries_lazy_load` is.

CREATE TABLE polygons (key Array(Tuple(Float64, Float64)), name String, value UInt64) ENGINE = Memory;
-- a simple polygon with tuple points: the square [0, 10] x [0, 10]
INSERT INTO polygons VALUES ([(0, 0), (10, 0), (10, 10), (0, 10)], 'square', 1);

SELECT 'a key of two attributes is rejected';
CREATE DICTIONARY d_two_key_attributes
(
    key Array(Tuple(Float64, Float64)),
    name String,
    value UInt64
)
PRIMARY KEY key, name
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase()))
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE())
SETTINGS(dictionary_lazy_load = 1);
SYSTEM RELOAD DICTIONARY d_two_key_attributes; -- { serverError BAD_ARGUMENTS }

SELECT 'a key that is neither a simple polygon nor a multi polygon is rejected';
CREATE DICTIONARY d_string_key
(
    key String,
    name String
)
PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase()))
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE())
SETTINGS(dictionary_lazy_load = 1);
SYSTEM RELOAD DICTIONARY d_string_key; -- { serverError BAD_ARGUMENTS }

SELECT 'range_min and range_max are rejected, with a source that is not ClickHouse';
CREATE DICTIONARY d_range_null_source
(
    key Array(Array(Array(Tuple(Float64, Float64)))),
    name String,
    r_start UInt64,
    r_end UInt64
)
PRIMARY KEY key
SOURCE(NULL())
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE())
RANGE(MIN r_start MAX r_end)
SETTINGS(dictionary_lazy_load = 1);
SYSTEM RELOAD DICTIONARY d_range_null_source; -- { serverError BAD_ARGUMENTS }

SELECT 'range_min and range_max are rejected, with a ClickHouse source on another server';
CREATE DICTIONARY d_range_remote_source
(
    key Array(Array(Array(Tuple(Float64, Float64)))),
    name String,
    r_start UInt64,
    r_end UInt64
)
PRIMARY KEY key
SOURCE(CLICKHOUSE(HOST '127.0.0.1' PORT 1 USER 'default' TABLE 'polygons' DB currentDatabase()))
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE())
RANGE(MIN r_start MAX r_end)
SETTINGS(dictionary_lazy_load = 1);
SYSTEM RELOAD DICTIONARY d_range_remote_source; -- { serverError BAD_ARGUMENTS }

SELECT 'a simple polygon of tuple points, read with the async executor';
CREATE DICTIONARY d_async
(
    key Array(Tuple(Float64, Float64)),
    name String,
    value UInt64
)
PRIMARY KEY key
SOURCE(CLICKHOUSE(TABLE 'polygons' DB currentDatabase()))
LIFETIME(0)
LAYOUT(POLYGON_SIMPLE())
SETTINGS(dictionary_lazy_load = 1, dictionary_use_async_executor = 1);
SELECT dictGetOrDefault('d_async', 'name', (5., 5.), 'none'), dictGetOrDefault('d_async', 'value', (5., 5.), 0);
SELECT dictGetOrDefault('d_async', 'name', (50., 50.), 'none'), dictGetOrDefault('d_async', 'value', (50., 50.), 0);
SELECT dictHas('d_async', (5., 5.)), dictHas('d_async', (50., 50.));

DROP DICTIONARY d_async;
DROP DICTIONARY d_range_remote_source;
DROP DICTIONARY d_range_null_source;
DROP DICTIONARY d_string_key;
DROP DICTIONARY d_two_key_attributes;
DROP TABLE polygons;
