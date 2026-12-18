-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- The `SKIP` and `SKIP REGEXP` rules of the requested `JSON` type apply to a `Parquet` `VARIANT` value.
INSERT INTO FUNCTION file(currentDatabase() || '_decoder_1.parquet', Parquet)
SELECT '{"a":1,"b":2,"c":{"d":3,"e":4},"f1":5,"g":{"f2":6}}'::JSON(max_dynamic_paths=0) AS j;

SELECT j FROM file(currentDatabase() || '_decoder_1.parquet', Parquet, 'j JSON(SKIP b, SKIP c.d, SKIP REGEXP \'^f\')') FORMAT TSVRaw;
SELECT j FROM file(currentDatabase() || '_decoder_1.parquet', Parquet, 'j JSON(SKIP c)') FORMAT TSVRaw;
SELECT j FROM file(currentDatabase() || '_decoder_1.parquet', Parquet, 'j JSON(max_dynamic_paths=0, SKIP REGEXP \'g[.]f\')') FORMAT TSVRaw;
