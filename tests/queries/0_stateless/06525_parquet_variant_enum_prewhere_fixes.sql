-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- With `output_format_parquet_enum_as_byte_array = 0` an enum member of a `Variant` is shredded as its underlying integer.
-- It is read back into the enum member, not into a wider integer member, which is written as its own type.
SET output_format_parquet_enum_as_byte_array = 0;
SET allow_suspicious_variant_types = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06525_enum8.parquet', Parquet)
SELECT CAST(CAST(1 AS Enum8('a' = 1)) AS Variant(Enum8('a' = 1), Int16)) AS v
UNION ALL SELECT CAST(toInt16(1) AS Variant(Enum8('a' = 1), Int16));
SELECT v, variantType(v) FROM file(currentDatabase() || '_06525_enum8.parquet', Parquet, 'v Variant(Enum8(\'a\' = 1), Int16)') ORDER BY variantType(v);

INSERT INTO FUNCTION file(currentDatabase() || '_06525_enum16.parquet', Parquet)
SELECT CAST(CAST(1 AS Enum16('a' = 1)) AS Variant(Enum16('a' = 1), Int32)) AS v
UNION ALL SELECT CAST(toInt32(1) AS Variant(Enum16('a' = 1), Int32));
SELECT v, variantType(v) FROM file(currentDatabase() || '_06525_enum16.parquet', Parquet, 'v Variant(Enum16(\'a\' = 1), Int32)') ORDER BY variantType(v);

SET output_format_parquet_json_as_variant = 1;

-- A deferred `PREWHERE` on a `JSON` subcolumn honors `short_circuit_function_evaluation`.
INSERT INTO FUNCTION file(currentDatabase() || '_06525_short_circuit.parquet', Parquet)
SELECT CAST(concat('{"a":', toString(number), '}') AS JSON(max_dynamic_paths=0)) AS j FROM numbers(3);
SELECT j.a FROM file(currentDatabase() || '_06525_short_circuit.parquet', Parquet, 'j JSON(a Int64)')
PREWHERE j.a = 0 OR intDiv(10, j.a) > 1
ORDER BY j.a
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- The whole `JSON` column is read while `PREWHERE` filters one of its declared paths.
INSERT INTO FUNCTION file(currentDatabase() || '_06525_parent.parquet', Parquet)
SELECT '{"x":1}'::JSON AS j UNION ALL SELECT '{"x":2}'::JSON;
SELECT j FROM file(currentDatabase() || '_06525_parent.parquet', Parquet, 'j JSON(x Int64)') PREWHERE j.x = 1;
SELECT j, j.x FROM file(currentDatabase() || '_06525_parent.parquet', Parquet, 'j JSON(x Int64)') PREWHERE j.x = 2;
