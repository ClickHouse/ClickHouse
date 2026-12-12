DROP DICTIONARY IF EXISTS squality_finite_float_bulk_dict;
DROP TABLE IF EXISTS squality_finite_float_bulk_source;

CREATE TABLE squality_finite_float_bulk_source
(
    k Float64,
    part UInt64,
    v UInt8
) ENGINE = Memory;
INSERT INTO squality_finite_float_bulk_source
SELECT toFloat64(1), number, toUInt8(1) FROM numbers(10000);

CREATE DICTIONARY squality_finite_float_bulk_dict
(
    k Float64,
    part UInt64,
    v UInt8 DEFAULT 0
)
PRIMARY KEY k, part
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'squality_finite_float_bulk_source'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT sum(dictHas('squality_finite_float_bulk_dict', (toFloat64(1), number)))
FROM numbers(10000)
SETTINGS max_block_size = 10000, max_threads = 1;

DROP DICTIONARY squality_finite_float_bulk_dict;
DROP TABLE squality_finite_float_bulk_source;

DROP DICTIONARY IF EXISTS squality_float32_exact_dict;
DROP TABLE IF EXISTS squality_float32_exact_source;

CREATE TABLE squality_float32_exact_source
(
    k Float32,
    part UInt64,
    v UInt8
) ENGINE = Memory;
INSERT INTO squality_float32_exact_source VALUES (toFloat32(0.1), 1, 1);

CREATE DICTIONARY squality_float32_exact_dict
(
    k Float32,
    part UInt64,
    v UInt8 DEFAULT 0
)
PRIMARY KEY k, part
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'squality_float32_exact_source'))
LAYOUT(COMPLEX_KEY_DIRECT());

SELECT dictHas('squality_float32_exact_dict', (toFloat32(0.1), toUInt64(1)));

DROP DICTIONARY squality_float32_exact_dict;
DROP TABLE squality_float32_exact_source;
