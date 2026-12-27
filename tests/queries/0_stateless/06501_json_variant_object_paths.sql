SET input_format_try_infer_variants = 1, schema_inference_make_columns_nullable = 1;

SELECT d FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":2}, {"d":{"b":3}}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":2}, {"d":{"b":3}}, {"d":{"a":1}}, {"d":{"b":4}}') FORMAT JSONEachRow;
SELECT d FROM format(JSONEachRow, '{"d":{"x":{"a":1}}}, {"d":2}, {"d":{"x":{"b":3}}}') FORMAT JSONEachRow;
