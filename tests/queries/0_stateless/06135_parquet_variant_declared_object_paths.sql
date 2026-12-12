-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- A declared path of the requested `JSON` type takes the whole object value instead of its nested paths.
INSERT INTO FUNCTION file(currentDatabase() || '_decoder_2.parquet', Parquet)
SELECT '{"a":{"x":1,"y":"s"},"b":{"x":2},"c":{"k":3}}'::JSON(max_dynamic_paths=0) AS j;

SELECT j FROM file(currentDatabase() || '_decoder_2.parquet', Parquet, 'j JSON(a JSON, b Tuple(x Int64), c Map(String, Int64))') FORMAT TSVRaw;
SELECT toTypeName(j.a), j.b.x, j.c['k'] FROM (SELECT materialize(j) AS j FROM file(currentDatabase() || '_decoder_2.parquet', Parquet, 'j JSON(a JSON, b Tuple(x Int64), c Map(String, Int64))')) FORMAT TSVRaw;
