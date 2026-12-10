-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- A `Parquet` `VARIANT` object read as `String` keeps its literal keys.
INSERT INTO FUNCTION file(currentDatabase() || '_decoder_6.parquet', Parquet)
SELECT '{"a.b":1,"c":{"d.e":"x"}}'::JSON(max_dynamic_paths=0) AS j
SETTINGS json_type_escape_dots_in_keys = 1;

SELECT j FROM file(currentDatabase() || '_decoder_6.parquet', Parquet, 'j String') FORMAT TSVRaw;
SELECT j FROM file(currentDatabase() || '_decoder_6.parquet', Parquet, 'j Nullable(String)') FORMAT TSVRaw;
