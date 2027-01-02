-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET enable_json_type = 1;
SET output_format_parquet_json_as_variant = 1;
SET allow_suspicious_variant_types = 1;

SELECT '-- A shredded object read into a declared Tuple or Map path of a requested JSON type';
INSERT INTO FUNCTION file(currentDatabase() || '_06413_object.parquet', Parquet)
SELECT '{"a":{"x":1,"y":"s"},"b":{"x":2},"c":{"k":3}}'::JSON AS j;
SELECT materialize(j).b.x, j.b.x FROM file(currentDatabase() || '_06413_object.parquet', Parquet, 'j JSON(b Tuple(x Int64))');
SELECT j, toTypeName(j.a), toTypeName(j.c) FROM file(currentDatabase() || '_06413_object.parquet', Parquet, 'j JSON(a Tuple(x Int64, y String), c Map(String, Int64))');
SELECT CAST('{"a":{"x":1,"y":"s"},"b":{"x":2},"c":{"k":3}}' AS JSON(b Tuple(x Int64))).b.x;

SELECT '-- An unsigned member is read back into its own arm, not into a wider signed one';
INSERT INTO FUNCTION file(currentDatabase() || '_06413_variant.parquet', Parquet)
SELECT CAST(toUInt8(7) AS Variant(UInt8, Int32)) AS v;
SELECT v, variantType(v), v.UInt8 FROM file(currentDatabase() || '_06413_variant.parquet', Parquet, 'v Variant(UInt8, Int32)');
