-- Tags: no-fasttest
-- no-fasttest: `Parquet` format is not supported in fasttest.

SET allow_experimental_dynamic_type = 1;
SET enable_json_type = 1;
SET enable_analyzer = 1;
SET engine_file_truncate_on_insert = 1;
SET output_format_parquet_use_custom_encoder = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

SELECT 'Enum name that is not valid UTF-8 is written as a binary';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_enum_utf8.parquet', Parquet)
SELECT CAST(CAST(1 AS Enum8('\xFF' = 1)) AS Dynamic) AS v;
SELECT hex(toString(v)) FROM file(currentDatabase() || '_06195_enum_utf8.parquet', Parquet, 'v Dynamic');

SELECT 'Enum member of a Variant reads back into it';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_enum_arm.parquet', Parquet)
SELECT CAST(CAST(1 AS Enum8('a' = 1)) AS Variant(Enum8('a' = 1), Array(UInt8))) AS v
UNION ALL SELECT CAST([1, 2]::Array(UInt8) AS Variant(Enum8('a' = 1), Array(UInt8)));
SELECT v, variantType(v) FROM file(currentDatabase() || '_06195_enum_arm.parquet', Parquet, 'v Variant(Enum8(\'a\' = 1), Array(UInt8))') ORDER BY toString(v);

SELECT 'SQL NULL of Dynamic and Variant stays NULL';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_sql_null.parquet', Parquet)
SELECT CAST(NULL AS Dynamic) AS v UNION ALL SELECT CAST(1 AS Dynamic) UNION ALL SELECT CAST('{"a":1}'::JSON AS Dynamic);
SELECT v, isNull(v) FROM file(currentDatabase() || '_06195_sql_null.parquet', Parquet, 'v Dynamic') ORDER BY toString(v);
INSERT INTO FUNCTION file(currentDatabase() || '_06195_sql_null_variant.parquet', Parquet)
SELECT CAST(NULL AS Variant(Int64, String)) AS v UNION ALL SELECT CAST('x' AS Variant(Int64, String));
SELECT v, isNull(v) FROM file(currentDatabase() || '_06195_sql_null_variant.parquet', Parquet, 'v Variant(Int64, String)') ORDER BY toString(v);

SET output_format_parquet_json_as_variant = 1;

SELECT 'Declared paths named null or empty stay in the residual';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_declared_null.parquet', Parquet)
SELECT CAST('{"null":1, "x":2}' AS JSON(max_dynamic_paths = 0, `null` Int64, x Int64)) AS j;
SELECT j FROM file(currentDatabase() || '_06195_declared_null.parquet', Parquet, 'j JSON');
SELECT j.`null`, j.x FROM file(currentDatabase() || '_06195_declared_null.parquet', Parquet, 'j JSON(`null` Int64, x Int64)');
INSERT INTO FUNCTION file(currentDatabase() || '_06195_declared_empty.parquet', Parquet)
SELECT CAST('{"":1, "x":2}' AS JSON(max_dynamic_paths = 0, x Int64)) AS j;
SELECT j FROM file(currentDatabase() || '_06195_declared_empty.parquet', Parquet, 'j JSON');

SELECT 'Object keys are matched case-sensitively';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_case.parquet', Parquet) SELECT '{"a":1}'::JSON AS j;
SELECT j.A FROM file(currentDatabase() || '_06195_case.parquet', Parquet, 'j JSON(A Nullable(Int64))')
SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT materialize(j).A FROM file(currentDatabase() || '_06195_case.parquet', Parquet, 'j JSON(A Nullable(Int64))')
SETTINGS input_format_parquet_case_insensitive_column_matching = 1;
SELECT J.a FROM file(currentDatabase() || '_06195_case.parquet', Parquet, 'J JSON(a Nullable(Int64))')
SETTINGS input_format_parquet_case_insensitive_column_matching = 1;

SELECT 'A missing declared path gets the default of its type';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_residual.parquet', Parquet)
SELECT CAST(raw AS JSON(max_dynamic_paths = 0)) AS j FROM values('raw String', ('{"a":7}'), ('{}'), ('{"b":1}'));
SELECT j.a, toTypeName(j.a) FROM file(currentDatabase() || '_06195_residual.parquet', Parquet, 'j JSON(a String)');
SELECT materialize(j).a FROM file(currentDatabase() || '_06195_residual.parquet', Parquet, 'j JSON(a String)');

SELECT 'A PREWHERE input that is not selected next to a declared path';
INSERT INTO FUNCTION file(currentDatabase() || '_06195_prewhere.parquet', Parquet)
SELECT CAST(raw AS JSON(kind String)) AS j, y FROM values('raw String, y UInt8', ('{"kind":"commit"}', 1), ('{"kind":"commit"}', 2), ('{"kind":"x"}', 1));
SELECT j.kind FROM file(currentDatabase() || '_06195_prewhere.parquet', Parquet, 'j JSON(kind String), y UInt8')
PREWHERE j.kind = 'commit' AND y = 1;
