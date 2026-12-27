-- https://github.com/ClickHouse/ClickHouse/issues/146873
-- JSON formats write a Map key as its text inside a JSON string. Keys of these types could not be read back.

SET allow_suspicious_low_cardinality_types = 1;

SELECT 'written keys are read back';
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(false, 1::UInt8, true, 2::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(LowCardinality(Bool), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(true::LowCardinality(Bool), 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(SimpleAggregateFunction(any, Bool), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(true, 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Array(String), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(['a', 'b"\''], 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Tuple(UInt8, String), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map((1::UInt8, 'a"'), 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Tuple(a UInt8, b String), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map((1, 'x')::Tuple(a UInt8, b String), 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Tuple(), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(tuple(), 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Point, UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map((1, 2)::Point, 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(Map(Bool, UInt8), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(map(true, 2::UInt8), 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(JSON, UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map('{"a" : {"b" : 42}}'::JSON, 1::UInt8) AS m)));
SELECT m FROM format(JSONEachRow, 'm Map(QBit(Float32, 8), UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map([1, 2, 3, 4, 5, 6, 7, 8]::QBit(Float32, 8), 1::UInt8) AS m)));

SELECT 'other JSON formats';
SELECT m FROM format(JSONCompactEachRow, 'm Map(Bool, UInt8)', '[{"true":1}]');
SELECT m FROM format(JSONColumns, 'm Map(Bool, UInt8)', '{"m":[{"true":1},{"false":2}]}');
SELECT m FROM format(JSON, 'm Map(Bool, UInt8)', '{"meta":[{"name":"m","type":"Map(Bool, UInt8)"}],"data":[{"m":{"true":1}}]}');

SELECT 'nested maps';
SELECT m FROM format(JSONEachRow, 'm Array(Map(Bool, UInt8))', '{"m":[{"true":1},{},{"false":2,"true":3}]}');
SELECT m, variantType(m) FROM format(JSONEachRow, 'm Variant(Map(Bool, UInt8), String)', '{"m":{"true":1}}');
SELECT m, variantType(m) FROM format(JSONEachRow, 'm Variant(Map(Array(UInt8), UInt8), String)', '{"m":{"[1,2]":1}}');
SELECT m, variantType(m) FROM format(JSONEachRow, 'm Variant(Map(Bool, UInt8), Map(String, UInt8))', '{"m":{"true":1,"a":2}}\n{"m":{"true":1}}\n{"m":{"a":1}}\n{"m":{"1":1}}');
-- 1 is not a Bool inside a Variant.
SELECT m, variantType(m) FROM format(JSONEachRow, 'm Variant(Map(Bool, UInt8), String)', '{"m":{"1":1}}');

SELECT 'bool representations';
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', (SELECT formatRowNoNewline('JSONEachRow', map(true, 1::UInt8) AS m))) SETTINGS bool_true_representation = 'Yes!';

SELECT 'unchanged';
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', '{"m":{true:1}}');
SELECT m FROM format(JSONEachRow, 'm Map(Array(UInt8), UInt8)', '{"m":{[1,2]:1}}');
SELECT m FROM format(JSONEachRow, 'm Map(UInt8, UInt8)', '{"m":{"true":1,"":2}}');
SELECT m, dynamicType(mapKeys(m)[1]) FROM format(JSONEachRow, 'm Map(Dynamic, UInt8)', '{"m":{"12":1}}');
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', '{"m":{"":1}}') SETTINGS input_format_json_empty_as_default = 1;
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', '{"m":{"true":1}}') SETTINGS input_format_json_empty_as_default = 1;
SELECT m FROM format(JSONEachRow, 'm Map(String, Bool)', '{"m":{"a":"true"}}'); -- { serverError CANNOT_PARSE_BOOL }

SELECT 'bad keys';
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', '{"m":{"maybe":1}}'); -- { serverError CANNOT_PARSE_BOOL }
SELECT m FROM format(JSONEachRow, 'm Map(Array(UInt8), UInt8)', '{"m":{"[1]x":1}}'); -- { serverError UNEXPECTED_DATA_AFTER_PARSED_VALUE }
-- A key that fails to parse leaves nothing behind.
SELECT m, variantType(m) FROM format(JSONEachRow, 'm Variant(Map(Array(UInt8), UInt8), String)', '{"m":{"[1]x":1}}\n{"m":{"[2]":3}}');
SET input_format_allow_errors_num = 1;
SELECT m FROM format(JSONEachRow, 'm Map(Array(UInt8), UInt8)', '{"m":{"[1]x":1}}\n{"m":{"[2]":3}}');
SELECT m FROM format(JSONEachRow, 'm Map(Tuple(UInt8, UInt8), UInt8)', '{"m":{"(1,2)x":1}}\n{"m":{"(3,4)":5}}');
SELECT m FROM format(JSONEachRow, 'm Map(JSON, UInt8)', '{"m":{"{\\"a\\":1}x":1}}\n{"m":{"{\\"a\\":2}":3}}');
SELECT m FROM format(JSONEachRow, 'm Map(Bool, UInt8)', '{"m":{"true":1,"maybe":2}}\n{"m":{"false":3}}');
