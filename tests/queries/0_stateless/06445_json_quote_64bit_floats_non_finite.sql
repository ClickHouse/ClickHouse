-- https://github.com/ClickHouse/ClickHouse/issues/146875

SET output_format_json_quote_64bit_floats = 1, output_format_json_quote_denormals = 0;

SELECT 1.5::Float64 AS finite, nan AS n, inf AS i, -inf AS mi, nan::Float32 AS f32, nan::Nullable(Float64) AS nullable,
    [nan, 1.5] AS arr, tuple(inf, 2.5) AS tup, map('k', -inf) AS m
FORMAT JSONEachRow;
SELECT toJSONString([nan, inf, -inf, 1.5]);

-- With quoted denormals the values keep their text.
SELECT 1.5::Float64 AS finite, nan AS n, inf AS i, -inf AS mi, [nan, 1.5] AS arr
FORMAT JSONEachRow
SETTINGS output_format_json_quote_denormals = 1;

-- The output is readable.
INSERT INTO FUNCTION file(currentDatabase() || '_06445.jsonl', JSONEachRow, 'f Float64, n Nullable(Float64), arr Array(Nullable(Float64)), finite Float64')
SELECT nan, inf, [-inf, 1.5], 2.5
SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_06445.jsonl', JSONEachRow, 'f Float64, n Nullable(Float64), arr Array(Nullable(Float64)), finite Float64')
SETTINGS input_format_null_as_default = 1;
