-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

-- A literal key with a dot and a nested path are different paths of a `Parquet` `VARIANT` value.
INSERT INTO FUNCTION file(currentDatabase() || '_decoder_3.parquet', Parquet)
SELECT '{"a.b":1,"a":{"b":2}}'::JSON(max_dynamic_paths=0) AS j
SETTINGS json_type_escape_dots_in_keys = 1;

SELECT j.`a%2Eb`, j.a.b FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON(`a%2Eb` Int64, `a.b` Int64)') SETTINGS json_type_escape_dots_in_keys = 1 FORMAT TSVRaw;
SELECT j.`a%2Eb`, j.a.b FROM (SELECT materialize(j) AS j FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON(`a%2Eb` Int64, `a.b` Int64)')) SETTINGS json_type_escape_dots_in_keys = 1 FORMAT TSVRaw;
SELECT j.`a%2Eb`.:Int64, j.a.b.:Int64 FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON') SETTINGS json_type_escape_dots_in_keys = 1 FORMAT TSVRaw;

-- Without `json_type_escape_dots_in_keys`, the literal key and the nested path are the same path, like in `JSON` parsing.
SELECT toJSONString(j) FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON(`a.b` Int64)') FORMAT TSVRaw; -- { serverError INCORRECT_DATA }
SELECT toJSONString(j) FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON') FORMAT TSVRaw; -- { serverError INCORRECT_DATA }
SELECT toJSONString(j) FROM file(currentDatabase() || '_decoder_3.parquet', Parquet, 'j JSON') SETTINGS type_json_skip_duplicated_paths = 1 FORMAT TSVRaw;
