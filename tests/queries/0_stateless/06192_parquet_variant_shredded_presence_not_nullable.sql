-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.
-- A missing shredded field of a `Parquet` `VARIANT` stays missing with `schema_inference_make_columns_nullable = 0`,
-- instead of being read as a present zero.

SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06192_presence.parquet', Parquet)
SELECT CAST(s AS JSON) AS j FROM values('s String', ('{"a":1}'), ('{"a":2}'), ('{}'));

INSERT INTO FUNCTION file(currentDatabase() || '_06192_residual.parquet', Parquet)
SELECT CAST(s AS JSON) AS j FROM values('s String', ('{"a":1}'), ('{"a":3}'), ('{}'), ('{"a":"x"}'));

SET schema_inference_make_columns_nullable = 0;

SELECT j.a FROM file(currentDatabase() || '_06192_presence.parquet', Parquet, 'j JSON(a Nullable(Int64))');
SELECT j FROM file(currentDatabase() || '_06192_presence.parquet', Parquet);
SELECT j FROM file(currentDatabase() || '_06192_residual.parquet', Parquet);
SELECT j.a, dynamicType(j.a) FROM file(currentDatabase() || '_06192_residual.parquet', Parquet);

SELECT 'control';
SELECT j.a FROM file(currentDatabase() || '_06192_presence.parquet', Parquet, 'j JSON(a Nullable(Int64))') SETTINGS schema_inference_make_columns_nullable = 1;
