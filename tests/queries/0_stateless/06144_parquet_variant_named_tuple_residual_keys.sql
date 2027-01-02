-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- The metadata dictionary of a `JSON` column written as a shredded `VARIANT` must contain the element names
-- of a named `Tuple` inside a typed path that stays in the residual `value`.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET enable_json_type = 1;
SET output_format_parquet_json_as_variant = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_writer_2.parquet', Parquet)
SELECT CAST('{"a":1,"t":{"x":{"k":2}}}', 'JSON(max_dynamic_paths=0, a Int64, t Tuple(x Map(String, UInt64)))') AS j;

SELECT tupleElement(c, 'path')
FROM file(currentDatabase() || '_writer_2.parquet', ParquetMetadata)
ARRAY JOIN columns AS c
ORDER BY 1;

SELECT toJSONString(j) FROM file(currentDatabase() || '_writer_2.parquet', Parquet, 'j JSON');
SELECT j.a, j.t FROM file(currentDatabase() || '_writer_2.parquet', Parquet, 'j JSON(a Int64, t Tuple(x Map(String, UInt64)))');
