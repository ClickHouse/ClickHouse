-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

-- Empty `JSON` keys are path components too: a leading, trailing or doubled dot in a flattened path
-- separates empty keys when the path is written as a `VARIANT` object.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET enable_json_type = 1;
SET output_format_parquet_json_as_variant = 1;

SELECT '-- Inferred shredding';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_4_residual.parquet', Parquet)
SELECT CAST(s, 'JSON') AS j
FROM values('s String', ('{"":{"":{"":42}}}'), ('{"a":{"":1}}'), ('{"b":{"":{"c":2}}}'), ('{"":{"d":3}}'), ('{"x":"y"}'));

SELECT toJSONString(j) FROM file(currentDatabase() || '_writer_4_residual.parquet', Parquet, 'j JSON') ORDER BY toString(j);

SELECT '-- One shredded path with an empty key';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_4_shredded.parquet', Parquet)
SELECT CAST(s, 'JSON') AS j
FROM values('s String', ('{"a":{"":1}}'), ('{"a":{"":2}}'));

SELECT toJSONString(j) FROM file(currentDatabase() || '_writer_4_shredded.parquet', Parquet, 'j JSON') ORDER BY toString(j);

SELECT '-- Shared data next to a declared typed path';
INSERT INTO FUNCTION file(currentDatabase() || '_writer_4_shared.parquet', Parquet)
SELECT CAST(s, 'JSON(max_dynamic_paths=0, a Int64)') AS j
FROM values('s String', ('{"a":1,"":{"":{"":42}}}'), ('{"a":2,"b":{"":3}}'));

SELECT toJSONString(j) FROM file(currentDatabase() || '_writer_4_shared.parquet', Parquet, 'j JSON') ORDER BY toString(j);
