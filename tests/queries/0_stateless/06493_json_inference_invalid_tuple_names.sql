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
DESC format(JSONEachRow, '{"d":{"a":1}}, {"d":{"":1,"a":[1]}}');
DESC format(JSONEachRow, '{"d":{"x":{"":1},"a":1}}, {"d":{"x":{"":1},"a":[1]}}'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

SELECT '-- Union of a file with a named Tuple and a file with JSON';
INSERT INTO FUNCTION file(currentDatabase() || '_06493_1.jsonl', TSVRaw, 's String') SELECT '{"d":{"a":1}}\n{"d":null}' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06493_2.jsonl', TSVRaw, 's String') SELECT '{"d":{"":2}}' SETTINGS engine_file_truncate_on_insert = 1;
DESC file(currentDatabase() || '_06493_{1,2}.jsonl', JSONEachRow) SETTINGS schema_inference_mode = 'union';
SELECT d FROM file(currentDatabase() || '_06493_{1,2}.jsonl', JSONEachRow) ORDER BY toString(d) SETTINGS schema_inference_mode = 'union';
SELECT d FROM file(currentDatabase() || '_06493_{1,2}.jsonl', JSONEachRow) ORDER BY toString(d) SETTINGS schema_inference_mode = 'union', input_format_try_infer_variants = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06493_3.json', TSVRaw, 's String') SELECT '{"r":{"d":{"a":1}}}' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06493_4.json', TSVRaw, 's String') SELECT '{"r":{"d":{"":2}}}' SETTINGS engine_file_truncate_on_insert = 1;
SELECT d FROM file(currentDatabase() || '_06493_{3,4}.json', JSONObjectEachRow) ORDER BY toString(d) SETTINGS schema_inference_mode = 'union';
-- A JSON type with parameters is not joined with a Tuple.
INSERT INTO FUNCTION file(currentDatabase() || '_06493_5.jsonl', TSVRaw, 's String') SELECT '["d"]\n["JSON(a Int64)"]\n[{"a":1}]' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_06493_6.jsonl', TSVRaw, 's String') SELECT '["d"]\n["Tuple(a Array(Int64))"]\n[{"a":[1]}]' SETTINGS engine_file_truncate_on_insert = 1;
SELECT d FROM file(currentDatabase() || '_06493_{5,6}.jsonl', JSONCompactEachRowWithNamesAndTypes) ORDER BY toString(d) SETTINGS schema_inference_mode = 'union', input_format_try_infer_variants = 1, input_format_with_types_use_header = 0;

SELECT '-- Variant';
DESC format(JSONEachRow, '{"d":[{"":0}, 1]}') SETTINGS input_format_try_infer_variants = 1;
SELECT * FROM format(JSONEachRow, '{"d":[{"":0}, 1]}') SETTINGS input_format_try_infer_variants = 1;
