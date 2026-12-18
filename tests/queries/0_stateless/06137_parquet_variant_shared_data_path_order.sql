-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- Paths of a `Parquet` `VARIANT` value are appended to the `JSON` shared data in sorted order.
INSERT INTO FUNCTION file(currentDatabase() || '_decoder_5.parquet', Parquet)
SELECT '{"a":{"z":1},"a-":2,"b":{"c":3,"d":{"e":4}},"b-c":5}'::JSON(max_dynamic_paths=0) AS j;

SELECT j.a.z, j.`a-`, j.b.c, j.b.d.e, j.`b-c`
FROM (SELECT materialize(j) AS j FROM file(currentDatabase() || '_decoder_5.parquet', Parquet, 'j JSON(max_dynamic_paths=0)'))
FORMAT TSVRaw;
SELECT JSONSharedDataPaths(j)
FROM (SELECT materialize(j) AS j FROM file(currentDatabase() || '_decoder_5.parquet', Parquet, 'j JSON(max_dynamic_paths=0)'))
FORMAT TSVRaw;
