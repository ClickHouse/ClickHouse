-- Tags: no-fasttest
-- no-fasttest: rapidjson is not built in the fast test.

-- rapidjson (allow_simdjson = 0, jsonMergePatch, prettyPrintJSON) must parse a JSON number to the nearest Float64,
-- like simdjson. toFloat64 is the oracle: it is correctly rounded with precise_float_parsing = 1.
SET precise_float_parsing = 1;

-- The nearest Float64 to 123456789012.123456 prints as 123456789012.12346.
SELECT JSONExtractFloat('{"x":123456789012.123456}', 'x') SETTINGS allow_simdjson = 0;
SELECT JSONExtract('{"x":[123456789012.123456]}', 'x', 'Array(Nullable(Float64))') SETTINGS allow_simdjson = 0;
SELECT JSONExtractRaw('{"x":123456789012.123456}', 'x') SETTINGS allow_simdjson = 0;
SELECT CAST('{"x":123456789012.123456}' AS JSON(x Float64)).x SETTINGS allow_simdjson = 0;
SELECT CAST('{"x":123456789012.123456}' AS JSON).x SETTINGS allow_simdjson = 0;
SELECT j.x FROM format(JSONEachRow, 'j JSON(x Float64)', '{"j":{"x":123456789012.123456}}') SETTINGS allow_simdjson = 0;
SELECT jsonMergePatch('{"x":123456789012.123456}', '{"y":1}');
SELECT JSONExtractFloat(prettyPrintJSON('{"x":-123456789012.123456}'), 'x');

-- Hard cases: subnormal boundary, exact halfway (rounds to even), above 2^53, DBL_MAX, an integer above UINT64_MAX,
-- and a literal longer than the 768 digits rapidjson keeps.
SELECT if(length(s) > 60, concat(substring(s, 1, 10), '... (', toString(length(s)), ' chars)'), s),
    JSONExtractFloat(concat('{"x":', s, '}'), 'x') = toFloat64(s)
FROM (SELECT arrayJoin([
    '2.2250738585072011e-308',
    '2.2250738585072012e-308',
    '1.00000000000000011102230246251565404236316680908203125',
    '1.00000000000000011102230246251565404236316680908203126',
    '9007199254740993.0',
    '7.038531e-26',
    '4.9406564584124654e-324',
    '0.30000000000000004',
    '1.7976931348623157e308',
    '123456789012345678901234567890',
    concat('1.', repeat('1', 100000))]) AS s)
SETTINGS allow_simdjson = 0;

-- More than 17 fraction digits and an exponent near INT_MIN: the value underflows to zero.
SELECT JSONExtractFloat('{"x":0.123456789012345678901234567890e-2147483629}', 'x') SETTINGS allow_simdjson = 0;
SELECT CAST('{"x":0.123456789012345678901234567890e-2147483629}' AS JSON(x Float64)).x SETTINGS allow_simdjson = 0;
SELECT JSONExtractFloat(jsonMergePatch('{"x":0.123456789012345678901234567890e-2147483629}', '{}'), 'x');
SELECT JSONExtractFloat(prettyPrintJSON('{"x":0.123456789012345678901234567890e-2147483629}'), 'x');

-- Number of mismatches with toFloat64 over 10000 numbers of each shape: 18-digit decimals, shortest round-trip texts
-- of arbitrary finite doubles, 27-digit integers, 17-digit mantissas with an exponent.
WITH
    concat(toString(cityHash64(number) % 1000000000000), '.', leftPad(toString(cityHash64(number, 1) % 1000000), 6, '0')) AS a,
    toString(reinterpretAsFloat64(cityHash64(number, 2))) AS b,
    concat(toString(cityHash64(number, 3) % 9000000000000000000 + 1000000000000000000), leftPad(toString(cityHash64(number, 4) % 100000000), 8, '0')) AS c,
    concat(toString(cityHash64(number, 5) % 100000000000000000), 'e', toString(toInt32(cityHash64(number, 6) % 581) - 290)) AS d
SELECT
    countIf(JSONExtractFloat(concat('{"x":', a, '}'), 'x') != toFloat64(a)),
    countIf(isFinite(toFloat64(b)) AND JSONExtractFloat(concat('{"x":', b, '}'), 'x') != toFloat64(b)),
    countIf(JSONExtractFloat(concat('{"x":', c, '}'), 'x') != toFloat64(c)),
    countIf(JSONExtractFloat(concat('{"x":', d, '}'), 'x') != toFloat64(d))
FROM numbers(10000) SETTINGS allow_simdjson = 0;

WITH
    concat(toString(cityHash64(number) % 1000000000000), '.', leftPad(toString(cityHash64(number, 1) % 1000000), 6, '0')) AS a,
    toString(reinterpretAsFloat64(cityHash64(number, 2))) AS b,
    concat(toString(cityHash64(number, 3) % 9000000000000000000 + 1000000000000000000), leftPad(toString(cityHash64(number, 4) % 100000000), 8, '0')) AS c,
    concat(toString(cityHash64(number, 5) % 100000000000000000), 'e', toString(toInt32(cityHash64(number, 6) % 581) - 290)) AS d
SELECT
    countIf(CAST(concat('{"x":', a, '}') AS JSON(x Float64)).x != toFloat64(a)),
    countIf(isFinite(toFloat64(b)) AND CAST(concat('{"x":', b, '}') AS JSON(x Float64)).x != toFloat64(b)),
    countIf(CAST(concat('{"x":', c, '}') AS JSON(x Float64)).x != toFloat64(c)),
    countIf(CAST(concat('{"x":', d, '}') AS JSON(x Float64)).x != toFloat64(d))
FROM numbers(10000) SETTINGS allow_simdjson = 0;

-- The outer reader is simdjson, so these count only the rapidjson parse inside jsonMergePatch / prettyPrintJSON.
WITH
    concat(toString(cityHash64(number) % 1000000000000), '.', leftPad(toString(cityHash64(number, 1) % 1000000), 6, '0')) AS a,
    toString(reinterpretAsFloat64(cityHash64(number, 2))) AS b,
    concat(toString(cityHash64(number, 3) % 9000000000000000000 + 1000000000000000000), leftPad(toString(cityHash64(number, 4) % 100000000), 8, '0')) AS c,
    concat(toString(cityHash64(number, 5) % 100000000000000000), 'e', toString(toInt32(cityHash64(number, 6) % 581) - 290)) AS d
SELECT
    countIf(JSONExtractFloat(jsonMergePatch(concat('{"x":', a, '}'), '{}'), 'x') != toFloat64(a)),
    countIf(isFinite(toFloat64(b)) AND JSONExtractFloat(jsonMergePatch(concat('{"x":', b, '}'), '{}'), 'x') != toFloat64(b)),
    countIf(JSONExtractFloat(jsonMergePatch(concat('{"x":', c, '}'), '{}'), 'x') != toFloat64(c)),
    countIf(JSONExtractFloat(jsonMergePatch(concat('{"x":', d, '}'), '{}'), 'x') != toFloat64(d))
FROM numbers(10000) SETTINGS allow_simdjson = 1;

WITH
    concat(toString(cityHash64(number) % 1000000000000), '.', leftPad(toString(cityHash64(number, 1) % 1000000), 6, '0')) AS a,
    toString(reinterpretAsFloat64(cityHash64(number, 2))) AS b,
    concat(toString(cityHash64(number, 3) % 9000000000000000000 + 1000000000000000000), leftPad(toString(cityHash64(number, 4) % 100000000), 8, '0')) AS c,
    concat(toString(cityHash64(number, 5) % 100000000000000000), 'e', toString(toInt32(cityHash64(number, 6) % 581) - 290)) AS d
SELECT
    countIf(JSONExtractFloat(prettyPrintJSON(concat('{"x":', a, '}')), 'x') != toFloat64(a)),
    countIf(isFinite(toFloat64(b)) AND JSONExtractFloat(prettyPrintJSON(concat('{"x":', b, '}')), 'x') != toFloat64(b)),
    countIf(JSONExtractFloat(prettyPrintJSON(concat('{"x":', c, '}')), 'x') != toFloat64(c)),
    countIf(JSONExtractFloat(prettyPrintJSON(concat('{"x":', d, '}')), 'x') != toFloat64(d))
FROM numbers(10000) SETTINGS allow_simdjson = 1;
