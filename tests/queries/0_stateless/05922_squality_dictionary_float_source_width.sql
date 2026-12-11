DROP DICTIONARY IF EXISTS squality_float_width_direct;
DROP DICTIONARY IF EXISTS squality_float_width_cache;
DROP TABLE IF EXISTS squality_float_width_source;

CREATE TABLE squality_float_width_source
(
    k Nullable(Float32),
    part UInt8,
    v String
) ENGINE = Memory;
INSERT INTO squality_float_width_source VALUES (NULL, 1, 'unrelated'), (1, 1, 'present');

CREATE DICTIONARY squality_float_width_direct
(
    k Float64,
    part UInt8,
    v String DEFAULT 'missing'
)
PRIMARY KEY k, part
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default' PASSWORD '' DB currentDatabase()
    TABLE 'squality_float_width_source'))
LAYOUT(COMPLEX_KEY_DIRECT())
SETTINGS(in_null_as_unknown = 0);

CREATE DICTIONARY squality_float_width_cache
(
    k Float64,
    part UInt8,
    v String DEFAULT 'missing'
)
PRIMARY KEY k, part
SOURCE(CLICKHOUSE(HOST 'localhost' PORT tcpPort() USER 'default' PASSWORD '' DB currentDatabase()
    TABLE 'squality_float_width_source'))
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 16))
LIFETIME(30)
SETTINGS(in_null_as_unknown = 0);

SELECT dictHas('squality_float_width_direct', (toFloat64(1), toUInt8(1))),
    dictGet('squality_float_width_direct', 'v', (toFloat64(1), toUInt8(1)));
SELECT dictHas('squality_float_width_cache', (toFloat64(1), toUInt8(1))),
    dictGet('squality_float_width_cache', 'v', (toFloat64(1), toUInt8(1)));

DROP DICTIONARY squality_float_width_direct;
DROP DICTIONARY squality_float_width_cache;
DROP TABLE squality_float_width_source;
