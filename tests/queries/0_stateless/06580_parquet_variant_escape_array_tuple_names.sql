-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET output_format_parquet_use_custom_encoder = 1;
SET output_format_parquet_json_as_variant = 1;
SET input_format_parquet_use_native_reader_v3 = 1;
SET engine_file_truncate_on_insert = 1;

SELECT 'Literal percent sequences in keys without json_type_escape_dots_in_keys';
SET json_type_escape_dots_in_keys = 0;
INSERT INTO FUNCTION file(currentDatabase() || '_06580_percent_dynamic.parquet', Parquet)
SELECT CAST(CAST('{"c%25d":7}' AS JSON) AS Dynamic) AS d;
SELECT toJSONString(d) FROM file(currentDatabase() || '_06580_percent_dynamic.parquet', Parquet, 'd Dynamic');

INSERT INTO FUNCTION file(currentDatabase() || '_06580_percent_declared.parquet', Parquet)
SELECT '{"c%25d":7, "e":{"f%2Eg":1}}'::JSON(`c%25d` Int64) AS j;
SELECT toJSONString(j), j.`c%25d` FROM file(currentDatabase() || '_06580_percent_declared.parquet', Parquet, 'j JSON(`c%25d` Int64)');
SELECT toJSONString(j) FROM file(currentDatabase() || '_06580_percent_declared.parquet', Parquet, 'j JSON');

SELECT 'Escaped keys with json_type_escape_dots_in_keys';
SET json_type_escape_dots_in_keys = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06580_escaped_dynamic.parquet', Parquet)
SELECT CAST(CAST('{"c%25d":7,"a.b":1}' AS JSON) AS Dynamic) AS d;
SELECT toJSONString(d) FROM file(currentDatabase() || '_06580_escaped_dynamic.parquet', Parquet, 'd Dynamic');
SET json_type_escape_dots_in_keys = 0;

SELECT 'A field of an array of objects in an unshredded and a shredded VARIANT';
INSERT INTO FUNCTION file(currentDatabase() || '_06580_array_residual.parquet', Parquet)
SELECT '{"a":[{"b":1},{"b":2}]}'::JSON(max_dynamic_paths=0) AS j
UNION ALL SELECT '{"c":1}'::JSON(max_dynamic_paths=0);
INSERT INTO FUNCTION file(currentDatabase() || '_06580_array_shredded.parquet', Parquet)
SELECT '{"a":[{"b":1},{"b":2}]}'::JSON(a Array(JSON(b Int64))) AS j;
SELECT `j.a.b` FROM file(currentDatabase() || '_06580_array_residual.parquet', Parquet, '`j.a.b` Array(Int64)') ORDER BY ALL;
SELECT `j.a.b` FROM file(currentDatabase() || '_06580_array_shredded.parquet', Parquet, '`j.a.b` Array(Int64)');

SELECT 'A field of an object in an unshredded VARIANT';
INSERT INTO FUNCTION file(currentDatabase() || '_06580_object_residual.parquet', Parquet)
SELECT '{"a":{"b":3}}'::JSON(max_dynamic_paths=0) AS j
UNION ALL SELECT '{"c":1}'::JSON(max_dynamic_paths=0)
UNION ALL SELECT '{"a":{"c":1}}'::JSON(max_dynamic_paths=0);
SELECT `j.a.b` FROM file(currentDatabase() || '_06580_object_residual.parquet', Parquet, '`j.a.b` Nullable(Int64)') ORDER BY ALL;

SELECT 'Named and unnamed tuples in Dynamic';
SELECT dynamicType(d), toJSONString(d)
FROM (SELECT arrayJoin([CAST(tuple(toUInt8(1)) AS Dynamic), CAST(CAST(tuple(toUInt8(2)) AS Tuple(`1` UInt8)) AS Dynamic)]) AS d);
SELECT dynamicType(d), toJSONString(d)
FROM (SELECT arrayJoin([CAST(CAST(tuple(toUInt8(2)) AS Tuple(`1` UInt8)) AS Dynamic), CAST(tuple(toUInt8(1)) AS Dynamic)]) AS d);
SELECT dynamicType(d), toJSONString(d)
FROM (SELECT arrayJoin([CAST([tuple(toUInt8(1))] AS Dynamic), CAST(CAST([tuple(toUInt8(2))] AS Array(Tuple(`1` UInt8))) AS Dynamic)]) AS d);
SELECT dynamicElement(CAST(tuple(toUInt8(1)) AS Dynamic), 'Tuple(`1` UInt8)');
SELECT dynamicElement(CAST(tuple(toUInt8(1)) AS Dynamic), 'Tuple(UInt8)');
