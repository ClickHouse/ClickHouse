SET enable_nullable_tuple_type = 1, schema_inference_make_columns_nullable = 2;

SELECT d, isNull(d) FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":null}');
SELECT isNull(d) FROM format(JSONEachRow, '{"d":null}, {"d":{"a":1}}, {"d":{"b":2}}');
SELECT isNullable(d) FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":{"a":2}}') LIMIT 1;

SET enable_nullable_tuple_type = 0;
SELECT isNullable(d) FROM format(JSONEachRow, '{"d":{"a":1}}, {"d":null}') LIMIT 1;
