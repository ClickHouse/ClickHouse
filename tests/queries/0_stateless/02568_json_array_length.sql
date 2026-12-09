-- { echoOn }
select JSONArrayLength(null);
select JSONArrayLength('');
select JSONArrayLength('[]');
select JSONArrayLength('[1,2,3]');
select JSONArrayLength('[[1,2],[5,6,7]]');
select JSONArrayLength('[{"a":123},{"b":"hello"}]');
select JSONArrayLength('[1,2,3,[33,44],{"key":[2,3,4]}]');
select JSONArrayLength('{"key":"not a json array"}');
select JSONArrayLength('[1,2,3,4,5');

select JSON_ARRAY_LENGTH('[1,2,3,4,5');
select JSON_ARRAY_LENGTH('[1,2,3,4,5]');

select JSONArrayLength(2);
select JSONArrayLength(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- An argument that is not a String is not parsed: an Array gives its number of elements, any other type gives NULL.
select JSONArrayLength([1,2,3]), JSONArrayLength([]), JSONArrayLength(materialize([1])), JSONArrayLength(tuple(1,2)), JSONArrayLength(map('a',1));
select JSONArrayLength(materialize(toLowCardinality('[1,2]'))), JSONArrayLength(materialize(toLowCardinality(toNullable('[1,2,3]')))), JSONArrayLength(materialize(toNullable('[1]'))), JSONArrayLength(materialize(toNullable(5)));
select JSONArrayLength(v), toTypeName(JSONArrayLength(v)) from (select arrayJoin([CAST('[1,2]', 'Variant(String, Array(UInt8), UInt8)'), CAST([1,2,3], 'Variant(String, Array(UInt8), UInt8)'), CAST(5, 'Variant(String, Array(UInt8), UInt8)'), NULL]) as v);

drop table if exists t_json_array_length;
create table t_json_array_length (id UInt64, j JSON(max_dynamic_types = 2), nj Nullable(JSON), k JSON(ta Array(UInt32)), arr Array(UInt32)) engine = MergeTree order by id;
insert into t_json_array_length values
    (1, '{"a":[1,2,3]}', '{"a":1}', '{"ta":[1,2]}', [1,2,3]),
    (2, '{"a":[{"x":1},{"y":2}]}', NULL, '{"ta":[]}', []),
    (3, '{"a":[1,"b"]}', '{}', '{}', [7]),
    (4, '{"a":[]}', '{"a":[1]}', '{"ta":[5]}', [1,1]),
    (5, '{"a":"[1,2]"}', '{}', '{}', []),
    (6, '{"a":"x"}', '{}', '{}', []),
    (7, '{"a":5}', '{}', '{}', []),
    (8, '{"a":1.5}', '{}', '{}', []),
    (9, '{"a":true}', '{}', '{}', []),
    (10, '{"b":1}', '{}', '{}', []),
    (11, '{"a":{"b":1}}', '{}', '{}', []);

-- A JSON value is an object; in a Dynamic subcolumn an Array value is counted, a String value is parsed and any other value is NULL.
select id, JSONArrayLength(j), JSONArrayLength(j.a), JSONArrayLength(j.^a), toTypeName(JSONArrayLength(j.a)), JSONArrayLength(nj), JSONArrayLength(k.ta), JSONArrayLength(arr) from t_json_array_length order by id settings optimize_functions_to_subcolumns = 0;
select id, JSONArrayLength(j), JSONArrayLength(j.a), JSONArrayLength(j.^a), toTypeName(JSONArrayLength(j.a)), JSONArrayLength(nj), JSONArrayLength(k.ta), JSONArrayLength(arr) from t_json_array_length order by id settings optimize_functions_to_subcolumns = 1;

-- The type alone decides for JSON, so no column is read; a Dynamic subcolumn is read.
select count() from (explain query tree select JSONArrayLength(j), JSONArrayLength(nj) from t_json_array_length) where explain ilike '%CONSTANT%constant_value: NULL, constant_value_type: Nullable(UInt64)%';
select count() from (explain query tree select JSONArrayLength(j.a) from t_json_array_length) where explain ilike '%CONSTANT%constant_value: NULL, constant_value_type: Nullable(UInt64)%';

-- An Array reads only its sizes.
select count() from (explain query tree select JSONArrayLength(arr), JSONArrayLength(k.ta) from t_json_array_length settings optimize_functions_to_subcolumns = 1) where explain ilike '%column_name: arr.size0,%' or explain ilike '%column_name: k.ta.size0,%';
select count() from (explain query tree select JSONArrayLength(j.a) from t_json_array_length settings optimize_functions_to_subcolumns = 1) where explain ilike '%size0%';

drop table t_json_array_length;
