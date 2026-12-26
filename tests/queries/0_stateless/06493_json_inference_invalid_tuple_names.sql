-- A JSON object with a key that cannot be the name of a `Tuple` element (empty or `null`) is inferred as `JSON`.
-- https://github.com/ClickHouse/ClickHouse/issues/56028

SET input_format_json_try_infer_named_tuples_from_objects = 1;

SELECT '-- Round trip of a Map with an empty key in Dynamic';
SELECT map('', 'x')::Dynamic AS d FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, 'd Dynamic', '{"d":{"":"x"}}') FORMAT JSONEachRow;

SELECT '-- Dynamic';
SELECT d, dynamicType(d) FROM format(JSONEachRow, 'd Dynamic', $$
{"d":{"":0}}
{"d":{"null":0}}
{"d":{"a":1,"":0}}
{"d":{"a":{"":0},"b":2}}
{"d":[{"":0},{"a":1}]}
{"d":{"":{}}}
{"d":{"a":1}}
$$);

SELECT '-- Schema inference, the key is only in the second row';
DESC format(JSONEachRow, '{"d":{"a":1}}, {"d":{"":{"b":[1]}}}');
SELECT * FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":{"":{"b":[1]}}}');

SELECT '-- A value and an object in one path are still ambiguous';
DESC format(JSONEachRow, '{"d":{"a":1}}, {"d":{"a":{"":1}}}'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
DESC format(JSONEachRow, '{"d":{"a":1}}, {"d":{"a":{"":1}}}') SETTINGS input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = 1;
SELECT * FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":{"a":{"":1}}}') SETTINGS input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = 1;

SELECT '-- But not inside an object inferred as JSON';
DESC format(JSONEachRow, '{"d":{"":1,"a":1}}, {"d":{"":1,"a":{"b":1}}}');
SELECT * FROM format(JSONEachRow, '{"d":{"":1,"a":1}}, {"d":{"":1,"a":{"b":1}}}');

SELECT '-- The same for value types that have no common type';
DESC format(JSONEachRow, '{"d":{"":1}}, {"d":{"":[1]}}');
SELECT * FROM format(JSONEachRow, '{"d":{"":1}}, {"d":{"":[1]}}');
DESC format(JSONEachRow, '{"d":{"":1,"a":1}}, {"d":{"":1,"a":[1]}}');
SELECT * FROM format(JSONEachRow, '{"d":{"":1,"a":1}}, {"d":{"":1,"a":[1]}}');
DESC format(JSONEachRow, '{"d":{"x":{"":1},"a":1}}, {"d":{"x":{"":1},"a":[1]}}'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

SELECT '-- Variant';
DESC format(JSONEachRow, '{"d":[{"":0}, 1]}') SETTINGS input_format_try_infer_variants = 1;
SELECT * FROM format(JSONEachRow, '{"d":[{"":0}, 1]}') SETTINGS input_format_try_infer_variants = 1;
