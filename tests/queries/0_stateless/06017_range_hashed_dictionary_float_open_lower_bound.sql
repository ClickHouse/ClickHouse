-- https://github.com/ClickHouse/ClickHouse/issues/137225

DROP DICTIONARY IF EXISTS 06017_dict_float64;
DROP DICTIONARY IF EXISTS 06017_dict_float32;
DROP DICTIONARY IF EXISTS 06017_dict_int64;
DROP TABLE IF EXISTS 06017_source_float64;
DROP TABLE IF EXISTS 06017_source_float32;
DROP TABLE IF EXISTS 06017_source_int64;

CREATE TABLE 06017_source_float64 (id UInt64, lo Nullable(Float64), hi Nullable(Float64), value String) ENGINE = Memory;
INSERT INTO 06017_source_float64 VALUES (1, NULL, 10, 'positive'), (2, NULL, -5, 'negative');

CREATE DICTIONARY 06017_dict_float64
(
    id UInt64,
    lo Nullable(Float64),
    hi Nullable(Float64),
    value String DEFAULT 'missing'
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE '06017_source_float64'))
LAYOUT(RANGE_HASHED())
RANGE(MIN lo MAX hi)
LIFETIME(0);

SELECT 'Float64';
SELECT id, point, dictHas('06017_dict_float64', id, point), dictGet('06017_dict_float64', 'value', id, point)
FROM (SELECT arrayJoin([1, 2]) AS id, arrayJoin([-1e300, -10., -1., 0., 1.]) AS point)
ORDER BY id, point;
SELECT * FROM 06017_dict_float64 ORDER BY id;

CREATE TABLE 06017_source_float32 (id UInt64, lo Nullable(Float32), hi Nullable(Float32), value String) ENGINE = Memory;
INSERT INTO 06017_source_float32 VALUES (1, NULL, 10, 'positive'), (2, NULL, -5, 'negative');

CREATE DICTIONARY 06017_dict_float32
(
    id UInt64,
    lo Nullable(Float32),
    hi Nullable(Float32),
    value String DEFAULT 'missing'
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE '06017_source_float32'))
LAYOUT(COMPLEX_KEY_RANGE_HASHED())
RANGE(MIN lo MAX hi)
LIFETIME(0);

SELECT 'Float32 complex key';
SELECT id, point, dictHas('06017_dict_float32', tuple(id), point), dictGet('06017_dict_float32', 'value', tuple(id), point)
FROM (SELECT arrayJoin([1, 2]) AS id, arrayJoin([toFloat32(-1e30), toFloat32(-10), toFloat32(-1), toFloat32(0), toFloat32(1)]) AS point)
ORDER BY id, point;
SELECT * FROM 06017_dict_float32 ORDER BY id;

CREATE TABLE 06017_source_int64 (id UInt64, lo Nullable(Int64), hi Nullable(Int64), value String) ENGINE = Memory;
INSERT INTO 06017_source_int64 VALUES (1, NULL, 10, 'positive'), (2, NULL, -5, 'negative');

CREATE DICTIONARY 06017_dict_int64
(
    id UInt64,
    lo Nullable(Int64),
    hi Nullable(Int64),
    value String DEFAULT 'missing'
)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE '06017_source_int64'))
LAYOUT(RANGE_HASHED())
RANGE(MIN lo MAX hi)
LIFETIME(0);

SELECT 'Int64';
SELECT id, point, dictHas('06017_dict_int64', id, point), dictGet('06017_dict_int64', 'value', id, point)
FROM (SELECT arrayJoin([1, 2]) AS id, arrayJoin([toInt64(-9223372036854775808), toInt64(-10), toInt64(-1), toInt64(0), toInt64(1)]) AS point)
ORDER BY id, point;

DROP DICTIONARY 06017_dict_float64;
DROP DICTIONARY 06017_dict_float32;
DROP DICTIONARY 06017_dict_int64;
DROP TABLE 06017_source_float64;
DROP TABLE 06017_source_float32;
DROP TABLE 06017_source_int64;
