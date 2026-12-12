-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- `VARIANT` shredding has no unsigned integer types: unsigned leaves are written as `typed_value` columns
-- of the narrowest signed type holding their range, never with an unsigned `INTEGER` annotation.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET allow_experimental_dynamic_type = 1;
SET enable_json_type = 1;
SET output_format_parquet_json_as_variant = 1;

SELECT '-- Inferred unsigned leaves of Dynamic';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_1_dynamic.parquet', Parquet)
SELECT
    CAST((number + 200)::UInt8 AS Dynamic) AS u8,
    CAST((number + 60000)::UInt16 AS Dynamic) AS u16,
    CAST((number + 4000000000)::UInt32 AS Dynamic) AS u32,
    CAST((number + 9000000000000000000)::UInt64 AS Dynamic) AS u64
FROM numbers(2);

SELECT tupleElement(c, 'path'), tupleElement(c, 'physical_type'), position(tupleElement(c, 'logical_type'), 'isSigned=false') = 0
FROM file(currentDatabase() || '_writer_1_dynamic.parquet', ParquetMetadata)
ARRAY JOIN columns AS c
WHERE tupleElement(c, 'path') LIKE '%typed_value%'
ORDER BY 1;

SELECT u8, dynamicType(u8), u16, dynamicType(u16), u32, dynamicType(u32), u64, dynamicType(u64)
FROM file(currentDatabase() || '_writer_1_dynamic.parquet', Parquet, 'u8 Dynamic, u16 Dynamic, u32 Dynamic, u64 Dynamic')
ORDER BY toString(u8);

SELECT '-- A UInt64 above the Int64 range stays in the residual value';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_1_uint64.parquet', Parquet)
SELECT CAST(arrayJoin([1, 2, 18446744073709551615])::UInt64 AS Dynamic) AS d;

SELECT tupleElement(c, 'path'), tupleElement(c, 'physical_type'), position(tupleElement(c, 'logical_type'), 'isSigned=false') = 0
FROM file(currentDatabase() || '_writer_1_uint64.parquet', ParquetMetadata)
ARRAY JOIN columns AS c
WHERE tupleElement(c, 'path') LIKE '%typed_value%'
ORDER BY 1;

SELECT d, dynamicType(d) FROM file(currentDatabase() || '_writer_1_uint64.parquet', Parquet, 'd Dynamic') ORDER BY toString(d);

SELECT '-- Declared unsigned typed paths of JSON';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_1_json.parquet', Parquet)
SELECT CAST('{"a":200,"b":42}', 'JSON(max_dynamic_paths=0, a UInt8, b UInt64)') AS j;

SELECT tupleElement(c, 'path'), tupleElement(c, 'physical_type'), position(tupleElement(c, 'logical_type'), 'isSigned=false') = 0
FROM file(currentDatabase() || '_writer_1_json.parquet', ParquetMetadata)
ARRAY JOIN columns AS c
WHERE tupleElement(c, 'path') LIKE '%typed_value%'
ORDER BY 1;

SELECT j.a, j.b FROM file(currentDatabase() || '_writer_1_json.parquet', Parquet, 'j JSON(a UInt8, b UInt64)');
