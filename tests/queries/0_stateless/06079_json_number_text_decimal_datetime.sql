-- Tags: no-fasttest
-- Typed Decimal, DateTime64, Time64 and DateTime paths of the JSON type and JSONExtract read a floating-point
-- JSON number from its text, not from the Float64 the parser computed, with both parsers.

SET allow_simdjson = 1;
SELECT '---- simdjson';

SELECT '-- typed JSON paths and JSONEachRow into JSON, next to a plain Decimal column';
SELECT
    toString(CAST('{"x":1577836800.123456789}' AS JSON(x Decimal(20, 9))).x),
    toUnixTimestamp64Nano(CAST('{"x":1577836800.123456789}' AS JSON(x DateTime64(9, 'UTC'))).x),
    toString(CAST('{"x":[0.12345678901234567890]}' AS JSON(x Array(Decimal(38, 20)))).x),
    toString(CAST('{"x":"1577836800.123456789"}' AS JSON(x Decimal(20, 9))).x);
SELECT toString(j.x) FROM format(JSONEachRow, 'j JSON(x Decimal(20, 9))', '{"j":{"x":1577836800.123456789}}');
SELECT toString(x) FROM format(JSONEachRow, 'x Decimal(20, 9)', '{"x":1577836800.123456789}');

SELECT '-- wrappers, wide Decimal, exponent, negative, big integer';
SELECT toString(CAST('{"x":1577836800.123456789}' AS JSON(x Nullable(Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":{"a":1577836800.123456789}}' AS JSON(x Tuple(a Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":{"k":1577836800.123456789}}' AS JSON(x Map(String, Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":1577836800.123456789}' AS JSON(x Variant(Decimal(20, 9), String))).x);
SELECT toString(CAST('{"x":[{"y":1577836800.123456789}]}' AS JSON(x Array(JSON(y Decimal(20, 9))))).x);
SELECT toUnixTimestamp(CAST('{"x":1703363853.9999999}' AS JSON(x LowCardinality(Nullable(DateTime('UTC'))))).x) SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT toString(CAST('{"x":12345678901234567890.12345678901234567890}' AS JSON(x Decimal(76, 38))).x), toString(toDecimal256('12345678901234567890.12345678901234567890', 38));
SELECT toString(CAST('{"x":1.577836800123456789e9}' AS JSON(x Decimal(20, 9))).x), toString(x) FROM format(JSONEachRow, 'x Decimal(20, 9)', '{"x":1.577836800123456789e9}');
SELECT toString(CAST('{"x":-1577836800.123456789}' AS JSON(x Decimal(20, 9))).x);
SELECT toString(CAST('{"x":123456789012345678901234567890}' AS JSON(x Decimal(38, 0))).x);

SELECT '-- JSONExtract';
SELECT toString(JSONExtract('{"x":1577836800.123456789}', 'x', 'Decimal(20, 9)'));
SELECT toString(JSONExtract('1577836800.123456789', 'Decimal(20, 9)'));
SELECT toUnixTimestamp64Nano(JSONExtract('{"x":1577836800.123456789}', 'x', 'DateTime64(9, \'UTC\')'));
SELECT toString(JSONExtract('{"x":1024.109063919}', 'x', 'Time64(9)'));
SELECT toUnixTimestamp(JSONExtract('{"x":1703363853.9999999}', 'x', 'DateTime(\'UTC\')'));
SELECT toString(JSONExtract('{"x":{"a":1577836800.123456789}}', 'x', 'Tuple(a Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":[1577836800.123456789]}', 'x', 'Array(Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":1577836800.123456789}', 'x', 'Nullable(Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":{"y":1577836800.123456789}}', 'x', 'JSON(y Decimal(20, 9))'));
SELECT toString(JSONExtractKeysAndValues('{"a":1577836800.123456789,"b":-0.123456789012345678}', 'Decimal(38, 18)'));
SELECT toString(JSONExtract('123456789012345678901234567890', 'Decimal(38, 0)'));

SELECT '-- Time64 and DateTime, next to a plain DateTime column';
SELECT toString(CAST('{"x":0.58}' AS JSON(x Time64(2))).x), toString(CAST('{"x":-0.58}' AS JSON(x Time64(2))).x);
SELECT toUnixTimestamp(CAST('{"x":1703363853.9999999}' AS JSON(x DateTime('UTC'))).x);
SELECT toUnixTimestamp(x) FROM format(JSONEachRow, 'x DateTime(\'UTC\')', '{"x":1703363853.9999999}');
SELECT toUnixTimestamp(CAST('{"x":1703363853000000000000000000000000000000e-30}' AS JSON(x DateTime('UTC'))).x), toUnixTimestamp64Milli(CAST('{"x":1703363853000000000000000000000000000000e-30}' AS JSON(x DateTime64(3, 'UTC'))).x), toUnixTimestamp(JSONExtract('{"x":1703363853000000000000000000000000000000e-30}', 'x', 'DateTime(\'UTC\')'));
SELECT toString(CAST('{"x":0.50999999999999999990}' AS JSON(x Time64(2))).x);

SELECT '-- the JSON that ClickHouse writes';
SELECT toString(CAST(formatRow('JSONEachRow', toDecimal128('1577836800.123456789', 9) AS x) AS JSON(x Decimal(38, 9))).x);

SELECT '-- Float64 and dynamic paths keep reading the Float64';
SELECT JSONExtract('{"x":1577836800.123456789}', 'x', 'Float64'), CAST('{"x":1577836800.123456789}' AS JSON(x Float64)).x;
SELECT dynamicType(CAST('{"x":1577836800.123456789}' AS JSON).x), CAST('{"x":1577836800.123456789}' AS JSON).x;

SELECT '-- conversions between JSON types';
SELECT toString(CAST(CAST('{"d":12345678901234567.12345678901234567891}' AS JSON(d Decimal(38, 20))), 'JSON(d Decimal(38, 18))').d), toString(toDecimal128('12345678901234567.12345678901234567891', 18));
SELECT toString(CAST(CAST('{"d":[12345678901234567.12345678901234567891]}' AS JSON(d Array(Decimal(38, 20)))), 'JSON(d Array(Decimal(38, 18)))').d);
SELECT toString(accurateCastOrNull(CAST('{"d":12345678901234567.12345678901234567891}' AS JSON(d Decimal(38, 20))), 'JSON(d Decimal(38, 18))').d);
SELECT toUnixTimestamp64Nano(CAST(CAST('{"d":1577836800.123456789}' AS JSON(d Decimal(20, 9))), 'JSON(d DateTime64(9, \'UTC\'))').d);
SELECT toString(CAST(CAST('{"d":12345678901234567.12345678901234567891}' AS JSON(d Decimal(38, 20))), 'JSON(d Decimal(38, 18))').d) SETTINGS json_use_optimized_type_conversion = 0;
SELECT toString(CAST(map('d', toDecimal128('12345678901234567.12345678901234567891', 20)), 'JSON(d Decimal(38, 20))').d);
SELECT toString(CAST(CAST(tuple(toDecimal128('12345678901234567.12345678901234567891', 20)), 'Tuple(d Decimal(38, 20))'), 'JSON(d Decimal(38, 20))').d);

SET allow_simdjson = 0;
SELECT '---- rapidjson';

SELECT '-- typed JSON paths and JSONEachRow into JSON, next to a plain Decimal column';
SELECT
    toString(CAST('{"x":1577836800.123456789}' AS JSON(x Decimal(20, 9))).x),
    toUnixTimestamp64Nano(CAST('{"x":1577836800.123456789}' AS JSON(x DateTime64(9, 'UTC'))).x),
    toString(CAST('{"x":[0.12345678901234567890]}' AS JSON(x Array(Decimal(38, 20)))).x),
    toString(CAST('{"x":"1577836800.123456789"}' AS JSON(x Decimal(20, 9))).x);
SELECT toString(j.x) FROM format(JSONEachRow, 'j JSON(x Decimal(20, 9))', '{"j":{"x":1577836800.123456789}}');
SELECT toString(x) FROM format(JSONEachRow, 'x Decimal(20, 9)', '{"x":1577836800.123456789}');

SELECT '-- wrappers, wide Decimal, exponent, negative, big integer';
SELECT toString(CAST('{"x":1577836800.123456789}' AS JSON(x Nullable(Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":{"a":1577836800.123456789}}' AS JSON(x Tuple(a Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":{"k":1577836800.123456789}}' AS JSON(x Map(String, Decimal(20, 9)))).x);
SELECT toString(CAST('{"x":1577836800.123456789}' AS JSON(x Variant(Decimal(20, 9), String))).x);
SELECT toString(CAST('{"x":[{"y":1577836800.123456789}]}' AS JSON(x Array(JSON(y Decimal(20, 9))))).x);
SELECT toUnixTimestamp(CAST('{"x":1703363853.9999999}' AS JSON(x LowCardinality(Nullable(DateTime('UTC'))))).x) SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT toString(CAST('{"x":12345678901234567890.12345678901234567890}' AS JSON(x Decimal(76, 38))).x), toString(toDecimal256('12345678901234567890.12345678901234567890', 38));
SELECT toString(CAST('{"x":1.577836800123456789e9}' AS JSON(x Decimal(20, 9))).x), toString(x) FROM format(JSONEachRow, 'x Decimal(20, 9)', '{"x":1.577836800123456789e9}');
SELECT toString(CAST('{"x":-1577836800.123456789}' AS JSON(x Decimal(20, 9))).x);
SELECT toString(CAST('{"x":123456789012345678901234567890}' AS JSON(x Decimal(38, 0))).x);

SELECT '-- JSONExtract';
SELECT toString(JSONExtract('{"x":1577836800.123456789}', 'x', 'Decimal(20, 9)'));
SELECT toString(JSONExtract('1577836800.123456789', 'Decimal(20, 9)'));
SELECT toUnixTimestamp64Nano(JSONExtract('{"x":1577836800.123456789}', 'x', 'DateTime64(9, \'UTC\')'));
SELECT toString(JSONExtract('{"x":1024.109063919}', 'x', 'Time64(9)'));
SELECT toUnixTimestamp(JSONExtract('{"x":1703363853.9999999}', 'x', 'DateTime(\'UTC\')'));
SELECT toString(JSONExtract('{"x":{"a":1577836800.123456789}}', 'x', 'Tuple(a Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":[1577836800.123456789]}', 'x', 'Array(Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":1577836800.123456789}', 'x', 'Nullable(Decimal(20, 9))'));
SELECT toString(JSONExtract('{"x":{"y":1577836800.123456789}}', 'x', 'JSON(y Decimal(20, 9))'));
SELECT toString(JSONExtractKeysAndValues('{"a":1577836800.123456789,"b":-0.123456789012345678}', 'Decimal(38, 18)'));
SELECT toString(JSONExtract('123456789012345678901234567890', 'Decimal(38, 0)'));

SELECT '-- Time64 and DateTime, next to a plain DateTime column';
SELECT toString(CAST('{"x":0.58}' AS JSON(x Time64(2))).x), toString(CAST('{"x":-0.58}' AS JSON(x Time64(2))).x);
SELECT toUnixTimestamp(CAST('{"x":1703363853.9999999}' AS JSON(x DateTime('UTC'))).x);
SELECT toUnixTimestamp(x) FROM format(JSONEachRow, 'x DateTime(\'UTC\')', '{"x":1703363853.9999999}');
SELECT toUnixTimestamp(CAST('{"x":1703363853000000000000000000000000000000e-30}' AS JSON(x DateTime('UTC'))).x), toUnixTimestamp64Milli(CAST('{"x":1703363853000000000000000000000000000000e-30}' AS JSON(x DateTime64(3, 'UTC'))).x), toUnixTimestamp(JSONExtract('{"x":1703363853000000000000000000000000000000e-30}', 'x', 'DateTime(\'UTC\')'));
SELECT toString(CAST('{"x":0.50999999999999999990}' AS JSON(x Time64(2))).x);

SELECT '-- the JSON that ClickHouse writes';
SELECT toString(CAST(formatRow('JSONEachRow', toDecimal128('1577836800.123456789', 9) AS x) AS JSON(x Decimal(38, 9))).x);

SELECT '-- Float64 and dynamic paths keep reading the Float64';
SELECT JSONExtract('{"x":1577836800.123456789}', 'x', 'Float64'), CAST('{"x":1577836800.123456789}' AS JSON(x Float64)).x;
SELECT dynamicType(CAST('{"x":1577836800.123456789}' AS JSON).x), CAST('{"x":1577836800.123456789}' AS JSON).x;
