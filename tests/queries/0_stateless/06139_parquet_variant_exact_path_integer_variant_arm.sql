-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- The columnar fast path for a direct `JSON` subcolumn of an unshredded `VARIANT` must produce a
-- `Variant` destination like the per-row path: a narrowed signed value maps back to the unsigned arm,
-- and a row without the path is `NULL` rather than the default of the arm.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET enable_json_type = 1;
SET allow_experimental_variant_type = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_reader_4_unsigned.parquet', Parquet)
SELECT '{"a":7}'::JSON(max_dynamic_paths = 0) AS j;

SELECT j.a, variantType(j.a)
FROM file(currentDatabase() || '_reader_4_unsigned.parquet', Parquet, 'j JSON(a Variant(UInt64, String))');

INSERT INTO FUNCTION file(currentDatabase() || '_reader_4_absent.parquet', Parquet)
SELECT * FROM values('n UInt8, j JSON(max_dynamic_paths = 0)', (1, '{"a":7}'), (2, '{"b":1}'), (3, '{"a":8}'));

SELECT n, j.a, variantType(j.a)
FROM file(currentDatabase() || '_reader_4_absent.parquet', Parquet, 'n UInt8, j JSON(a Variant(UInt64, String))')
ORDER BY n;

SELECT n, j.a, variantType(j.a)
FROM file(currentDatabase() || '_reader_4_absent.parquet', Parquet, 'n UInt8, j JSON(a Variant(Int64, String))')
ORDER BY n;
