-- Tags: no-fasttest
-- no-fasttest: the RapidJSON parser is not built in the Fast test

-- The allowed differences of the `JSONExtract*` family on a `JSON` value from its document `j::String`, and the
-- consequences of the `JSON` type for these functions. Every line shows the result on `j` and on `j::String`.

SET output_format_json_quote_64bit_integers = 0, output_format_json_quote_64bit_floats = 0, output_format_json_quote_denormals = 0,
    output_format_json_quote_decimals = 0, output_format_decimal_trailing_zeros = 0, output_format_float_precision = 0,
    output_format_json_validate_utf8 = 0, json_type_escape_dots_in_keys = 0, type_json_skip_null_typed_paths = 0,
    allow_simdjson = 1, input_format_try_infer_integers = 1, input_format_json_try_infer_numbers_from_strings = 0;

SELECT '-- 1. A key with a dot is a path of keys';
SELECT JSONExtractInt(j, 'a.b'), JSONExtractInt(j::String, 'a.b'), JSONExtractInt(j::String, 'a', 'b')
FROM (SELECT '{"a":{"b":1}}'::JSON AS j);
SELECT JSONExtractInt(j, materialize('a.b')), JSONExtractInt(j::String, materialize('a.b')), JSONKey(j, 'a.b'), JSONKey(j::String, 'a', 'b')
FROM (SELECT '{"a":{"b":1}}'::JSON AS j);
SELECT JSONExtractIntCaseInsensitive(j, 'A.B'), JSONExtractIntCaseInsensitive(j::String, 'A.B'), JSONHas(j, 'a..b'), JSONHas(j::String, 'a', '', 'b')
FROM (SELECT '{"a":{"b":1,"":{"b":2}}}'::JSON AS j);
SELECT '-- with json_type_escape_dots_in_keys = 1 a key with a dot is one key';
SELECT JSONExtractInt(j, 'a.b'), JSONExtractInt(j::String, 'a.b'), JSONExtractInt(j, 'a', 'b'), JSONExtractKeys(j)
FROM (SELECT '{"a.b":1,"a":{"b":2}}'::JSON AS j)
SETTINGS json_type_escape_dots_in_keys = 1;

SELECT '-- 2. Deeper than 1024 levels';
SELECT isValidJSON(j), isValidJSON(j::String), JSONExtractInt(j, repeat('a.', 1099) || 'a'), JSONExtractInt(j::String, repeat('a.', 1099) || 'a')
FROM (SELECT CAST(concat('{"', repeat('a.', 1099), 'a":1}'), 'JSON') AS j);

SELECT '-- 6.1 Integral Float64 of 2^53 and more, integral Float32 of 2^24 and more: the stored value';
SELECT JSONExtractRaw(j, 'f'), JSONExtractRaw(j::String, 'f'), JSONExtractUInt(j, 'f'), JSONExtractUInt(j::String, 'f')
FROM (SELECT '{"f":9223372036854775808}'::JSON(f Float64) AS j);
SELECT JSONExtractRaw(j, 'f'), JSONExtractRaw(j::String, 'f')
FROM (SELECT '{"f":1099511627776}'::JSON(f Float32) AS j);

SELECT '-- 6.2 Integral Float64 above the 64-bit range, below 1e21: a Double';
SELECT JSONType(j, 'f'), JSONType(j::String, 'f'), JSONExtractRaw(j, 'f'), JSONExtractRaw(j::String, 'f')
FROM (SELECT '{"f":1e20}'::JSON(f Float64) AS j);

DROP TABLE IF EXISTS t_06135_numbers;
CREATE TABLE t_06135_numbers (j JSON(i Int128, f Float64, w Int512, d Decimal(38, 0), e Decimal(38, 2))) ENGINE = Memory;
INSERT INTO t_06135_numbers VALUES ('{"i":170141183460469231731687303715884105727,"f":123456789.12345679,
    "w":-170141183460469231731687303715884105728000,"d":123456789012345678901234567890,"e":1000000000000000000000000000}');

SELECT '-- 6.3 Integers above the 64-bit range with RapidJSON: the digits';
SELECT JSONExtract(j, 'i', 'Int128'), JSONExtract(j::String, 'i', 'Int128'), JSONType(j, 'i'), JSONType(j::String, 'i')
FROM t_06135_numbers
SETTINGS allow_simdjson = 0;
SELECT JSONType(j, 'w'), JSONType(j::String, 'w'), JSONType(j, 'd'), JSONType(j::String, 'd'), JSONType(j, 'e'), JSONType(j::String, 'e'),
    JSONExtractRaw(j, 'd'), JSONExtractRaw(j::String, 'd')
FROM t_06135_numbers
SETTINGS allow_simdjson = 0;
SELECT JSONType(j, 'w'), JSONType(j::String, 'w'), JSONType(j, 'd'), JSONType(j::String, 'd'), JSONExtractRaw(j, 'd'), JSONExtractRaw(j::String, 'd')
FROM t_06135_numbers
SETTINGS allow_simdjson = 1;

SELECT '-- 6.4 Doubles with RapidJSON: the stored value';
SELECT JSONExtractFloat(j, 'f'), JSONExtractFloat(j::String, 'f')
FROM t_06135_numbers
SETTINGS allow_simdjson = 0;
DROP TABLE t_06135_numbers;

SELECT '-- output_format_float_precision: the stored value';
SELECT JSONExtractFloat(j, 'f') = 1.23456, JSONExtractFloat(j::String, 'f') = 1.23, JSONExtractRaw(j::String, 'f')
FROM (SELECT '{"f":1.23456}'::JSON(f Float64) AS j)
SETTINGS output_format_float_precision = 2;
SELECT JSONExtractFloat(j, 'f') = 1.23456, JSONExtractFloat(j::String, 'f') = 1.23, JSONExtractRaw(j, 'f'), JSONExtractRaw(j::String, 'f')
FROM (SELECT '{"f":1.23456}'::JSON(f Float32) AS j)
SETTINGS output_format_float_precision = 2;

SELECT '-- Keys are in the order of the paths, as in the document';
SELECT JSONExtractKeys(j), JSONExtractKeys(j::String), JSONExtractRaw(j)
FROM (SELECT '{"a":{"x":1},"a-c":2,"a!":3}'::JSON AS j);

SELECT '-- A value and a sub-object with the same key: the value is the first member';
SELECT JSONExtractInt(j, 'a'), JSONLength(j), JSONExtractInt(j, 'a', 'b'), j.a.b, JSONExtractRaw(j), JSONExtractRaw(j::String)
FROM (SELECT '{"a":1,"a.b":2}'::JSON AS j)
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

SELECT '-- A typed path is always present, and the root is an object';
SELECT JSONHas(j, 't'), JSONExtractRaw(j), JSONType(j), JSONLength(j)
FROM (SELECT '{}'::JSON(t Int64, n Nullable(String)) AS j);
SELECT JSONHas(j, 'n'), JSONExtractRaw(j)
FROM (SELECT '{}'::JSON(t Int64, n Nullable(String)) AS j)
SETTINGS type_json_skip_null_typed_paths = 1;

SELECT '-- The calls of https://github.com/ClickHouse/ClickHouse/issues/134171';
DROP TABLE IF EXISTS t_06135;
CREATE TABLE t_06135 (j JSON) ENGINE = Memory;
INSERT INTO t_06135 VALUES ('{"a":{"b":1},"d":[1,2,3],"s":"x"}');
SELECT JSONLength(j), JSONType(j, 'a'), JSONExtractKeys(j), isValidJSON(j), JSONExtractStringCaseInsensitive(j, 'S') FROM t_06135;
SELECT JSONExtractKeys(j, 'a'), JSONExtractArrayRaw(j, 'd'), JSONExtract(j, 'd', 'Array(Int64)'), JSONKey(j, 1), JSONExtractInt(j, 'd', 1), JSONExtractString(j, materialize('s'))
FROM t_06135;
SELECT JSONExtractKeysAndValuesRaw(j), JSONExtractRaw(j, 'a'), JSONExtract(j, 'a', 'Tuple(b Int64)') FROM t_06135;
DROP TABLE t_06135;

SELECT '-- JSONExtractLeafValues and JSONExtractLeafPathsAndValues do not accept JSON';
SELECT JSONExtractLeafValues('{"a":1}'::JSON); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT JSONExtractLeafPathsAndValues('{"a":1}'::JSON); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
