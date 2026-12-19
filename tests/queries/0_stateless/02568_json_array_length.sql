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

select JSONArrayLength(2); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
select JSONArrayLength(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A JSON value is always an object, so the result is NULL, as for its text.
select JSONArrayLength('{"a":[1,2,3]}'::JSON), JSONArrayLength('{}'::JSON), toTypeName(JSONArrayLength('{"a":[1]}'::JSON));
select JSONArrayLength(CAST('{"a":[1]}', 'Nullable(JSON)')), JSONArrayLength(CAST(NULL, 'Nullable(JSON)')), toTypeName(JSONArrayLength(CAST(NULL, 'Nullable(JSON)')));

drop table if exists t_json_array_length;
create table t_json_array_length
(
    id UInt64,
    j JSON(max_dynamic_paths = 2, max_dynamic_types = 1, ta Array(UInt32), tj JSON, td Decimal(10, 2), tn Nullable(Int64)),
    nj Nullable(JSON),
    d Dynamic(max_types = 1),
    v Variant(String, JSON)
) engine = MergeTree order by id;
insert into t_json_array_length select
    number + 1,
    ['{"a":[1,2,3],"b":{"c":[[1],[2]]},"ta":[1,2]}', '{"a":[{"x":1},{"y":2}],"tj":{"k":[1]},"td":1.5,"tn":5,"e":""}', '{"p":1,"q":"s","r":[true],"a":1,"a.b":2,"b":{"c":"x"}}', '{}'][number + 1],
    ['{"a":[1]}', NULL, '{}', '{"x":null}'][number + 1],
    [CAST('{"x":[1,2]}'::JSON, 'Dynamic'), CAST('[1,2,3]', 'Dynamic'), CAST('{}'::JSON, 'Dynamic'), CAST('abc', 'Dynamic')][number + 1],
    [CAST('[1,2]', 'Variant(String, JSON)'), CAST('{"y":[]}'::JSON, 'Variant(String, JSON)'), CAST('abc', 'Variant(String, JSON)'), NULL][number + 1]
from numbers(4);

-- Equal to the result on the text, also for a JSON value inside Dynamic and Variant.
select id, JSONArrayLength(j), JSONArrayLength(j::String), JSONArrayLength(j.tj), JSONArrayLength(j.^b),
    JSONArrayLength(nj), JSONArrayLength(nj::Nullable(String)),
    JSONArrayLength(d), JSONArrayLength(d::String), JSONArrayLength(v), JSONArrayLength(v::Nullable(String))
from t_json_array_length order by id;
select toTypeName(JSONArrayLength(j)), toTypeName(JSONArrayLength(nj)), toTypeName(JSONArrayLength(d)), toTypeName(JSONArrayLength(v)) from t_json_array_length limit 1;

-- The type alone decides, so the JSON columns are not read.
select count() from (explain query tree select JSONArrayLength(j), JSONArrayLength(nj), JSONArrayLength(j.tj) from t_json_array_length)
where explain ilike '%CONSTANT%constant_value: NULL, constant_value_type: Nullable(UInt64)%';

drop table t_json_array_length;
