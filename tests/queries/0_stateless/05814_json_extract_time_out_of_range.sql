-- `JSONExtract` and a `JSON` typed path must not store an integer outside the range of `Time` (-999:59:59 to 999:59:59).

SELECT JSONExtract('{"t":18446744073709551615}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":4294967297}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":-4294967297}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":2147483648}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":2147483647}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":-2147483648}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":3600000}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":-3600000}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":4294967297}', 't', 'Time');
SELECT JSONExtract(materialize('{"t":4294967297}'), 't', 'Nullable(Time)');
SELECT JSONExtractKeysAndValues('{"a":18446744073709551615,"b":4294967297,"c":45045,"d":3600000}', 'Nullable(Time)');

SELECT CAST('{"t":4294967297}' AS JSON(t Time)); -- { serverError INCORRECT_DATA }
SELECT CAST('{"t":18446744073709551615}' AS JSON(t Time)); -- { serverError INCORRECT_DATA }
SELECT CAST('{"t":3600000}' AS JSON(t Time)); -- { serverError INCORRECT_DATA }
SELECT CAST('{"t":4294967297}' AS JSON(t Time)) SETTINGS type_json_skip_invalid_typed_paths = 1;

-- Values that already behaved correctly.
SELECT JSONExtract('{"t":45045}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":-45045}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":"12:30:45"}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":3599999}', 't', 'Nullable(Time)');
SELECT JSONExtract('{"t":-3599999}', 't', 'Nullable(Time)');
SELECT CAST('{"t":45045}' AS JSON(t Time));
SELECT CAST('{"t":3599999}' AS JSON(t Time));

-- The same for Time64: ticks outside -999:59:59.9... to 999:59:59.9... are rejected.
SELECT JSONExtract('{"t":3600000000}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":-3600000000}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":1700000000123}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":3600000}', 't', 'Nullable(Time64(0))');
SELECT JSONExtract('{"t":3600000000000000}', 't', 'Nullable(Time64(9))');
SELECT JSONExtract('{"t":3600000.5}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":-1e7}', 't', 'Nullable(Time64(0))');
SELECT JSONExtract('{"t":3600000000}', 't', 'Time64(3)');
SELECT JSONExtract(materialize('{"t":3600000000}'), 't', 'Nullable(Time64(3))');
SELECT JSONExtractKeysAndValues('{"a":3600000000,"b":1e9,"c":45045123,"d":-3600000000}', 'Nullable(Time64(3))');
SELECT variantType(JSONExtract('{"t":1700000000123}', 't', 'Variant(String, Time64(3))')), variantType(JSONExtract('{"t":1e9}', 't', 'Variant(String, Time64(3))'));
SELECT CAST('{"t":3600000000}' AS JSON(t Time64(3))); -- { serverError INCORRECT_DATA }
SELECT CAST('{"t":1e9}' AS JSON(t Time64(3))); -- { serverError INCORRECT_DATA }
SELECT CAST('{"t":3600000000}' AS JSON(t Time64(3))) SETTINGS type_json_skip_invalid_typed_paths = 1;

-- Time64 values that already behaved correctly.
SELECT JSONExtract('{"t":3599999999}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":-3599999999}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":3599999}', 't', 'Nullable(Time64(0))');
SELECT JSONExtract('{"t":3599999999999999}', 't', 'Nullable(Time64(9))');
SELECT JSONExtract('{"t":3599999.5}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":18446744073709551615}', 't', 'Nullable(Time64(3))');
SELECT JSONExtract('{"t":"12:30:45.123"}', 't', 'Nullable(Time64(3))');
SELECT variantType(JSONExtract('{"t":42}', 't', 'Variant(String, Time64(3))'));
SELECT CAST('{"t":3599999999}' AS JSON(t Time64(3)));
