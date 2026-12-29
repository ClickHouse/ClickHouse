SET input_format_try_infer_variants = 1, schema_inference_make_columns_nullable = 1;

SELECT d FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":2}, {"d":{"b":3}}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":2}, {"d":{"b":3}}, {"d":{"a":1}}, {"d":{"b":4}}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":{"x":{"a":1}}}, {"d":2}, {"d":{"x":{"b":3}}}') FORMAT JSONEachRow;

SELECT d FROM format(JSONEachRow, '{"d":[{"a":1}]}, {"d":2}, {"d":[{"b":3}]}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":2}, {"d":{"a":{"b":3}}}')
SETTINGS input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects = 1
FORMAT JSONEachRow;

SET engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_union_1.jsonl'), LineAsString, 'line String') SELECT '{"d":{"a":1}}\n{"d":2}';
INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_union_2.jsonl'), LineAsString, 'line String') SELECT '{"d":{"b":3}}\n{"d":4}';
SELECT d FROM file(concat(currentDatabase(), '_variant_union_{1,2}.jsonl'), JSONEachRow)
ORDER BY _file, toJSONString(d) SETTINGS schema_inference_mode = 'union' FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":[{"a":1},1]}, {"d":2}, {"d":[{"b":3},1]}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":[[{"a":1}],2,[{"b":3}]]}') FORMAT JSONEachRow;

INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_object_1.json'), LineAsString, 'line String') SELECT '{"row1":{"d":{"a":1}},"row2":{"d":2}}';
INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_object_2.json'), LineAsString, 'line String') SELECT '{"row3":{"d":{"b":3}},"row4":{"d":4}}';
SELECT d FROM file(concat(currentDatabase(), '_variant_object_{1,2}.json'), JSONObjectEachRow)
ORDER BY _file, toJSONString(d) SETTINGS schema_inference_mode = 'union' FORMAT JSONEachRow;

INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_arr_1.jsonl'), LineAsString, 'line String') SELECT '{"d":[{"a":1}]}\n{"d":2}';
INSERT INTO FUNCTION file(concat(currentDatabase(), '_variant_arr_2.jsonl'), LineAsString, 'line String') SELECT '{"d":[{"b":3}]}\n{"d":4}';
SELECT d FROM file(concat(currentDatabase(), '_variant_arr_{1,2}.jsonl'), JSONEachRow)
ORDER BY _file, toJSONString(d) SETTINGS schema_inference_mode = 'union' FORMAT JSONEachRow;

SELECT d FROM format(JSONEachRow, '{"d":[[{"a":1},null]]}, {"d":2}, {"d":[[{"b":3},null]]}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":[[{"a":1}]]}, {"d":2}, {"d":[[null,{"b":3}]]}') FORMAT JSONEachRow;
