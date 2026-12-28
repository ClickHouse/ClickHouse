-- Tests for the `JSON(DEFAULT PATH TYPE T)` type modifier: every value of a non-typed
-- path is coerced/validated against T at insert, and JSON null is normalized to a missing path.

-- The type modifier round-trips through the type name.
select toTypeName(CAST('{}' as JSON(DEFAULT PATH TYPE Int64)));
select toTypeName(CAST('{}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE String, d UInt32)));

-- DEFAULT PATH TYPE rejects Nothing, Nullable(Nothing), Dynamic, Variant, JSON/Object, AggregateFunction,
-- SimpleAggregateFunction, empty Tuple(), Map and named Tuple; a duplicated DEFAULT PATH TYPE argument is also rejected.
-- Nullable(X), LowCardinality(Nullable(X)) and non-empty unnamed Tuple are allowed.
create table bad1 (j JSON(DEFAULT PATH TYPE String, DEFAULT PATH TYPE Int64)) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad2 (j JSON(DEFAULT PATH TYPE Nullable(Nothing))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad3 (j JSON(DEFAULT PATH TYPE Dynamic)) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad4 (j JSON(DEFAULT PATH TYPE Variant(Int64, String))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad5 (j JSON(DEFAULT PATH TYPE JSON)) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad6 (j JSON(DEFAULT PATH TYPE Map(String, Int64))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad7 (j JSON(DEFAULT PATH TYPE Tuple(x Int64))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad8 (j JSON(DEFAULT PATH TYPE Nullable(Tuple(x Int64)))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad9 (j JSON(DEFAULT PATH TYPE Tuple())) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad10 (j JSON(DEFAULT PATH TYPE Array(Tuple()))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad11 (j JSON(DEFAULT PATH TYPE AggregateFunction(sum, UInt64))) engine=Memory; -- {serverError BAD_ARGUMENTS}
create table bad12 (j JSON(DEFAULT PATH TYPE SimpleAggregateFunction(sum, UInt64))) engine=Memory; -- {serverError BAD_ARGUMENTS}
select CAST('{}' AS JSON(DEFAULT PATH TYPE Nothing)); -- {serverError BAD_ARGUMENTS}
-- Nested Nullable, LowCardinality and parametric types are fine.
select j, toTypeName(j.a) from (select CAST('{"a":[1,null]}' AS JSON(DEFAULT PATH TYPE Array(Nullable(UInt32)))) as j);
select j, toTypeName(j.a) from (select CAST('{"a":"x"}' AS JSON(DEFAULT PATH TYPE LowCardinality(String))) as j);
select j, j.a, toTypeName(j.a) from (select CAST('{"a":"2020-01-02 03:04:05"}' AS JSON(DEFAULT PATH TYPE DateTime('UTC'))) as j);

-- A typed path literally named `default` is still a typed path, not the modifier.
select j, j.default, toTypeName(j), toTypeName(j.default), toTypeName(j.x) from (select CAST('{"default":7,"x":8}' AS JSON(default UInt8)) as j);
select j, j.default, toTypeName(j), toTypeName(j.default), toTypeName(j.x) from (select CAST('{"default":7,"x":8}' AS JSON(default UInt8, DEFAULT PATH TYPE String)) as j);
create table test_default_path (j1 JSON(default UInt8), j2 JSON(default UInt8, DEFAULT PATH TYPE String)) engine=MergeTree order by tuple() settings object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_default_path values ('{"default":1,"x":2}', '{"default":3,"x":4}');
detach table test_default_path;
attach table test_default_path;
select j1, j2, toTypeName(j1), toTypeName(j2), toTypeName(j2.default), toTypeName(j2.x) from test_default_path;
drop table test_default_path;

-- Non-typed-path values are coerced/validated against the default path type.
-- Missing paths are read as default(T), without an implicit Nullable wrapper.
create table source (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=Memory;
insert into source format JSONAsObject
{"a" : 1, "b" : 10}
{"b" : 20, "c" : 30}
{}
{"a" : 2, "c" : 40}
{"a" : 3}
{};

-- Incompatible non-null values fail insertion (DEFAULT PATH TYPE is a contract).
insert into source values ('{"a" : "not_a_number"}'); -- { error INCORRECT_DATA }
insert into source values ('{"a" : [1,2]}'); -- { error INCORRECT_DATA }
-- But with type_json_skip_invalid_typed_paths they are skipped (the path becomes missing).
insert into source settings type_json_skip_invalid_typed_paths=1 values ('{"a" : "not_a_number", "b" : 50}');
-- JSON null is normalized to a missing path.
insert into source values ('{"a" : null, "z" : 60}');

select json from source order by toString(json);
drop table source;

-- Values are coerced to the DEFAULT PATH TYPE at insert (not stored with their natural JSON type),
-- so mixed numeric types in the same path are normalized (1 -> 1.0 in Float64, 2.5 stays 2.5).
drop table if exists test_coerce;
create table test_coerce (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Float64)) engine=Memory;
insert into test_coerce values ('{"a" : 1}'), ('{"a" : 2.5}'), ('{}');
select json, json.a from test_coerce order by toString(json);
drop table test_coerce;

-- String default path type.
drop table if exists test_string;
create table test_string (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE String)) engine=Memory;
insert into test_string values ('{"a" : "x", "b" : "y"}'), ('{"a" : "z"}'), ('{}'), ('{"c" : "w"}');
select json, json.a, json.b from test_string order by toString(json);
drop table test_string;

-- Type-hint subcolumns on dynamic paths: a hint equal to the DEFAULT PATH TYPE (as bare T or
-- Nullable(T)) is redundant and stripped; the result type is T (the declared default path type).
drop table if exists test_hints;
create table test_hints (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=Memory;
insert into test_hints values ('{"a" : 1}'), ('{}'), ('{"a" : 3}');
select toTypeName(json.a.:`Int64`) from test_hints limit 1;
select toTypeName(json.a.:`Nullable(Int64)`) from test_hints limit 1;
select json.a.:`Int64`, json.a.:`Nullable(Int64)` from test_hints order by toString(json);
drop table test_hints;

-- Same without DEFAULT PATH TYPE: result type is Nullable(T).
drop table if exists test_hints_no_default;
create table test_hints_no_default (json JSON(max_dynamic_paths=0)) engine=Memory;
insert into test_hints_no_default values ('{"a" : 1}'), ('{}'), ('{"a" : 3}');
select toTypeName(json.a.:`Int64`) from test_hints_no_default limit 1;
select json.a.:`Int64` from test_hints_no_default order by toString(json);
drop table test_hints_no_default;

-- With dynamic paths enabled, values are also coerced to the DEFAULT PATH TYPE (not stored
-- with their natural JSON type): the subcolumn has the declared type T.
drop table if exists test_dynamic;
create table test_dynamic (json JSON(DEFAULT PATH TYPE Float64, max_dynamic_paths=10)) engine=Memory;
insert into test_dynamic values ('{"a" : 1}'), ('{"b" : 2.5}'), ('{}');
select json, toTypeName(json.a), toTypeName(json.b) from test_dynamic order by toString(json);
drop table test_dynamic;

-- Nested objects inherit the DEFAULT PATH TYPE: values at any depth are coerced/validated.
drop table if exists test_nested;
create table test_nested (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=Memory;
insert into test_nested values ('{"a" : {"b" : 1}}'), ('{"a" : {"b" : 2, "c" : 3}}'), ('{}');
select json, json.^`a` from test_nested order by toString(json);
insert into test_nested select cast('{"a" : {"b" : "not_a_number"}}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)); -- {serverError INCORRECT_DATA}
drop table test_nested;

-- Sub-object reads through shared data with ADVANCED serialization preserve explicit default values
-- ({"a":{"b":0}}) because all DEFAULT PATH TYPE runtime paths are stored as Variant(T).
drop table if exists test_subobject_shared;
create table test_subobject_shared (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=MergeTree order by tuple() settings object_serialization_version='v3', object_shared_data_serialization_version='advanced', object_shared_data_serialization_version_for_zero_level_parts='advanced', object_shared_data_buckets_for_wide_part=1, object_shared_data_buckets_for_compact_part=1;
insert into test_subobject_shared values ('{"a" : {"b" : 0}}'), ('{"a" : {"b" : 2}}'), ('{}');
select 'before merge';
select arrayStringConcat(arraySort(groupArray(toString(json.^`a`))), '|') from test_subobject_shared;
optimize table test_subobject_shared final;
select 'after merge';
select arrayStringConcat(arraySort(groupArray(toString(json.^`a`))), '|') from test_subobject_shared;
drop table test_subobject_shared;

-- getLeastSupertype: JSON with a different DEFAULT PATH TYPE or different typed paths falls back
-- to a type without the modifier; the same modifier and typed paths keep it.
select toTypeName(if(dummy, CAST('{"a":1}' as JSON(DEFAULT PATH TYPE Int64)), CAST('{"a":1}' as JSON(DEFAULT PATH TYPE String))));
select x, toTypeName(x) from (select [CAST('{"a":"x"}' AS JSON(DEFAULT PATH TYPE Int64, a String)), CAST('{}' AS JSON(DEFAULT PATH TYPE Int64))] as x);
select x, toTypeName(x) from (select [CAST('{"a":"x"}' AS JSON(DEFAULT PATH TYPE Int64, a String)), CAST('{"a":"y"}' AS JSON(DEFAULT PATH TYPE Int64, a String))] as x);

-- Typed paths are still typed paths (not coerced by DEFAULT PATH TYPE).
drop table if exists test_typed_vs_default;
create table test_typed_vs_default (json JSON(DEFAULT PATH TYPE Int64, s String)) engine=Memory;
insert into test_typed_vs_default values ('{"s" : "text", "a" : 5}');
select json, json.s, json.a, toTypeName(json.s) from test_typed_vs_default;
drop table test_typed_vs_default;

-- max_dynamic_types does not affect runtime paths stored as Variant(T).
drop table if exists test_shared_variant;
create table test_shared_variant (json JSON(DEFAULT PATH TYPE Int64, max_dynamic_paths=10, max_dynamic_types=0)) engine=Memory;
insert into test_shared_variant values ('{"a" : 1}'), ('{"b" : 2}');
select json, toTypeName(json.a), toTypeName(json.b) from test_shared_variant order by toString(json);
drop table test_shared_variant;

-- Array default path type.
drop table if exists test_array_dpt;
create table test_array_dpt (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Array(Int64))) engine=MergeTree order by tuple()
    settings object_serialization_version='v3', object_shared_data_serialization_version='map', object_shared_data_serialization_version_for_zero_level_parts='map', object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_array_dpt values ('{"a" : [1,2,3]}'), ('{"b" : []}'), ('{}');
select json, json.a, json.b from test_array_dpt order by toString(json);
insert into test_array_dpt select cast('{"a" : "not_an_array"}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Array(Int64))); -- {serverError INCORRECT_DATA}
select count() from test_array_dpt;
select json.a.:`Array(Int64)`.size0, json.b.:`Array(Int64)`.size0 from test_array_dpt order by toString(json);
drop table test_array_dpt;

-- Subcolumns of T retain their boundary after removing a redundant type hint.
create table test_array_runtime (json JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Array(Int64))) engine=MergeTree order by tuple()
    settings object_serialization_version='v3', object_shared_data_serialization_version_for_zero_level_parts='advanced', object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_array_runtime values ('{"a":[1,2],"b":[3]}'), ('{}');
select json.a.:`Array(Int64)`.size0, json.b.:`Array(Int64)`.size0 from test_array_runtime order by toString(json);
drop table test_array_runtime;

-- Reading a runtime path together with the whole object from a Wide part shares the `Variant(T)`
-- stream between both readers (also with read prefetch).
drop table if exists test_runtime_and_object;
create table test_runtime_and_object (json JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) engine=MergeTree order by tuple() settings min_bytes_for_wide_part=0, object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_runtime_and_object values ('{"a":1,"b":2}'), ('{}');
select json.a, json from test_runtime_and_object order by toString(json) settings local_filesystem_read_prefetch=0;
select json.a, json from test_runtime_and_object order by toString(json) settings local_filesystem_read_prefetch=1;
drop table test_runtime_and_object;

-- Dynamic paths (max_dynamic_paths > 0) with shared-data overflow: values coerced to T everywhere,
-- read back as T from both dynamic paths and shared data.
drop table if exists test_dyn_overflow;
create table test_dyn_overflow (json JSON(DEFAULT PATH TYPE Int64, max_dynamic_paths=2)) engine=Memory;
insert into test_dyn_overflow values ('{"a":1,"b":2}'), ('{"a":3,"c":4}'), ('{"d":5,"e":6,"f":7}'), ('{}');
select json, json.a, json.c, json.f, toTypeName(json.f) from test_dyn_overflow order by toString(json);
drop table test_dyn_overflow;

-- Sub-object subcolumn carries the modifier and reads as T.
drop table if exists test_subobj_read;
create table test_subobj_read (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=Memory;
insert into test_subobj_read values ('{"a":{"b":1,"c":2}}'), ('{"a":{"b":3}}'), ('{}');
select json, json.^`a`, toTypeName(json.^`a`), json.a.b.c from test_subobj_read order by toString(json);
drop table test_subobj_read;

-- Combined subcolumn (json.@a) returns Dynamic: the literal value wins when the path is present
-- in the row (even if it equals default(T)), otherwise the sub-object, NULL if neither.
-- Both runtime paths and shared data (MAP and ADVANCED) preserve explicit default(T).
drop table if exists test_combined;
create table test_combined (id UInt32, j0 JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64), j JSON(DEFAULT PATH TYPE Int64)) engine=MergeTree order by id
    settings object_serialization_version='v3', object_shared_data_serialization_version='map', object_shared_data_serialization_version_for_zero_level_parts='map', object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_combined select number, x, x from (select number, ['{"a":5}', '{"a":{"b":6}}', '{}', '{"a" : 0, "a" : {"b" : 1}}'][number + 1] as x from numbers(4));
select j0, j0.@`a`, toTypeName(j0.@`a`), j.@`a` from test_combined order by id;
optimize table test_combined final;
select j0.@`a`, j.@`a` from test_combined order by id;
-- Same in memory.
select j.@`a` from (select CAST(arrayJoin(['{"a":5}', '{"a":{"b":6}}', '{}', '{"a" : 0, "a" : {"b" : 1}}']) AS JSON(DEFAULT PATH TYPE Int64)) as j);
drop table test_combined;

-- The combined subcolumn keeps T exactly (not a JSON-inferred type).
select toString(j.@b), dynamicType(j.@b) from (select CAST('{"b":[1,2]}' AS JSON(DEFAULT PATH TYPE Array(Int64))) as j);
select j.@b, dynamicType(j.@b) from (select CAST('{"b":18446744073709551615}' AS JSON(DEFAULT PATH TYPE UInt64)) as j);
select j.@b, dynamicType(j.@b) from (select CAST('{"b":"2020-01-02 03:04:05"}' AS JSON(DEFAULT PATH TYPE DateTime('UTC'))) as j);
drop table if exists test_combined_type;
create table test_combined_type (a JSON(DEFAULT PATH TYPE Array(Int64)), u JSON(DEFAULT PATH TYPE UInt64), d JSON(DEFAULT PATH TYPE DateTime('UTC'))) engine=Memory;
insert into test_combined_type values ('{"b":[1,2]}', '{"b":18446744073709551615}', '{"b":"2020-01-02 03:04:05"}');
select toString(a.@b), dynamicType(a.@b), u.@b, dynamicType(u.@b), d.@b, dynamicType(d.@b) from test_combined_type;
drop table test_combined_type;

-- Changing DEFAULT PATH TYPE converts old values to the new type.
drop table if exists test_alter_dpt;
create table test_alter_dpt (json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) engine=MergeTree order by tuple() settings object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_alter_dpt values ('{"a":5}'), ('{}');
alter table test_alter_dpt modify column json JSON(max_dynamic_paths=0, DEFAULT PATH TYPE String);
insert into test_alter_dpt values ('{"a":"hello"}');
select json, json.a, toTypeName(json.a) from test_alter_dpt order by json.a;
optimize table test_alter_dpt final;
select json, json.a from test_alter_dpt order by json.a;
drop table test_alter_dpt;

-- CAST and ALTER between `JSON` and `JSON(DEFAULT PATH TYPE Int64)` in both directions.
select CAST(CAST('{"a":1,"b":"2"}' AS JSON) AS JSON(DEFAULT PATH TYPE Int64)) as j, JSONAllPathsWithTypes(j);
select CAST(CAST('{"a":"x"}' AS JSON) AS JSON(DEFAULT PATH TYPE Int64)); -- {serverError INCORRECT_DATA}
select CAST(CAST('{"a":1,"b":"2"}' AS JSON(DEFAULT PATH TYPE Int64)) AS JSON) as j, JSONAllPathsWithTypes(j);
drop table if exists test_alter_plain;
create table test_alter_plain (j JSON) engine=MergeTree order by tuple() settings object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_alter_plain values ('{"a":1,"b":"2"}');
alter table test_alter_plain modify column j JSON(DEFAULT PATH TYPE Int64);
select j, JSONAllPathsWithTypes(j), toTypeName(j.a) from test_alter_plain;
alter table test_alter_plain modify column j JSON;
select j, JSONAllPathsWithTypes(j), toTypeName(j.a) from test_alter_plain;
drop table test_alter_plain;

-- Physical runtime columns are Variant(T) and overflow shared data stores raw T (not encoded Dynamic blobs).
SELECT dumpColumnStructure(materialize(CAST('{"a":0,"b":1}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64))));
SELECT dumpColumnStructure(materialize(CAST('{"a":"","b":"x"}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String))));
SELECT j, j.a, JSONAllPaths(j), JSONAllPathsWithTypes(j), JSONAllValues(j), j.@a FROM (SELECT CAST('{"a":0,"b":1}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) AS j);
SELECT j, j.a, JSONAllPaths(j), JSONAllPathsWithTypes(j), JSONAllValues(j), length(toString(j.@a)) FROM (SELECT CAST('{"a":"","b":"x"}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String)) AS j);

-- Non-null defaults in shared storage are retained by path/value aggregates.
SELECT distinctJSONPaths(j), distinctJSONPathsAndTypes(j), mergedJSONPatch(j, 1) FROM (SELECT CAST('{"a":0,"b":0}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) AS j);
SELECT distinctJSONPaths(j), distinctJSONPathsAndTypes(j), mergedJSONPatch(j, 1) FROM (SELECT CAST('{"a":"","b":""}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String)) AS j);
SELECT arrayMap(x -> toString(x), [CAST('{"a":0,"b":1}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)), CAST('{"a":0,"b":1}' AS JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String))]);

-- A missing path and an explicit default value are distinguished through sparse Variant(T)
-- runtime paths: a missing path is a NULL discriminator and is never densified to default(T)
-- in output, path enumeration or hashes. Moving paths between runtime and shared storage
-- (via merge or flattening) must not change any of this.

drop table if exists test_missing_vs_default;
create table test_missing_vs_default (json JSON(DEFAULT PATH TYPE Int64)) engine=Memory;
insert into test_missing_vs_default values ('{"a" : 0}'), ('{}');
select json, has(JSONAllPaths(json), 'a'), json.a from test_missing_vs_default order by toString(json);
select sipHash64(json) from test_missing_vs_default order by toString(json);
-- GROUP BY uses batched weak hashes (computeHashInto) over sparse Variant(T) runtime paths:
-- a missing path must not be confused with a present default value or read past the nested column.
select json, count() from test_missing_vs_default group by json order by json;
insert into test_missing_vs_default values ('{"a" : 0}'), ('{}');
select json, count() from test_missing_vs_default group by json order by json;
drop table test_missing_vs_default;

-- Non-Nullable String default path type: explicit empty string is preserved via Variant(String), while missing path reads as '' on extraction.
drop table if exists test_missing_vs_default_string;
create table test_missing_vs_default_string (json JSON(DEFAULT PATH TYPE String)) engine=Memory;
insert into test_missing_vs_default_string values ('{"a" : ""}'), ('{}'), ('{"a" : "x"}');
select json, has(JSONAllPaths(json), 'a'), json.a from test_missing_vs_default_string order by toString(json);
drop table test_missing_vs_default_string;

-- Nullable DEFAULT PATH TYPE: dynamic paths are Variant(X), missing reads as NULL, explicit default(X) is preserved.
drop table if exists test_nullable_dpt;
create table test_nullable_dpt (id UInt64, json JSON(max_dynamic_paths = 2, DEFAULT PATH TYPE Nullable(Int64)))
engine=MergeTree order by id settings min_bytes_for_wide_part = 0, index_granularity = 2, object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_nullable_dpt values (1, '{"a": 1, "b": 0, "c": 0}'), (2, '{"a": null, "b": null}'), (3, '{}'), (4, '{"a": 0, "b": 2, "c": 5}');
select id, json, json.a, json.b, json.c, json.a.:`Nullable(Int64)`.null, json.b.:`Nullable(Int64)`.null, json.c.:`Nullable(Int64)`.null, toTypeName(json.a), toTypeName(json.a.:`Nullable(Int64)`.null) from test_nullable_dpt order by id;
select id, JSONAllPaths(json), JSONAllPathsWithTypes(json), JSONAllValues(json), has(json, 'a'), has(json, 'b'), has(json, 'c') from test_nullable_dpt order by id;
select id, json.@a, dynamicType(json.@a) from test_nullable_dpt order by id;
select distinctJSONPaths(json), distinctJSONPathsAndTypes(json) from test_nullable_dpt;
-- Wide part with prefetch + PREWHERE reading whole column and subcolumns together.
select id, json.a, json.b, json from test_nullable_dpt prewhere json.a is not null order by id settings local_filesystem_read_prefetch = 1, max_threads = 1;
select id, json, json.a, json.b from test_nullable_dpt where json.b is not null order by id settings local_filesystem_read_prefetch = 1, max_threads = 1;
optimize table test_nullable_dpt final;
select id, json, json.a, json.b, json.c, json.a.:`Nullable(Int64)`.null from test_nullable_dpt order by id;
drop table test_nullable_dpt;

-- LowCardinality(Nullable(String)): empty string is preserved, missing reads as NULL.
drop table if exists test_lc_nullable_dpt;
create table test_lc_nullable_dpt (id UInt64, json JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE LowCardinality(Nullable(String))))
engine=MergeTree order by id settings min_bytes_for_wide_part = 0, index_granularity = 2, object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_lc_nullable_dpt values (1, '{"a": "", "b": ""}'), (2, '{}'), (3, '{"a": "hi", "b": "yo"}');
select id, json, json.a, json.b, isNull(json.a), isNull(json.b), toTypeName(json.a), has(JSONAllPaths(json), 'a'), has(JSONAllPaths(json), 'b') from test_lc_nullable_dpt order by id;
optimize table test_lc_nullable_dpt final;
select id, json, json.a, json.b, isNull(json.a), isNull(json.b) from test_lc_nullable_dpt order by id;
drop table test_lc_nullable_dpt;

-- Array default path type: reading `.size0` subcolumn reads only the size stream.
drop table if exists test_array_size0_dpt;
create table test_array_size0_dpt (id UInt64, json JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE Array(Int64)))
engine=MergeTree order by id settings min_bytes_for_wide_part = 0, object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_array_size0_dpt values (1, '{"a": [1, 2, 3], "b": [10]}'), (2, '{"a": [], "b": [20, 30]}'), (3, '{}');
select id, json.a.:`Array(Int64)`.size0, json.b.:`Array(Int64)`.size0, toTypeName(json.a.:`Array(Int64)`.size0) from test_array_size0_dpt order by id;
drop table test_array_size0_dpt;

-- generateRandom builds Variant(X) runtime paths and Array(Tuple(String, X)) shared data.
select distinctJSONPathsAndTypes(json) from (select json from generateRandom('json JSON(DEFAULT PATH TYPE LowCardinality(String), max_dynamic_paths = 2, a.b UInt8)', 1, 5, 2) limit 100);
select count(), countIf(length(JSONAllPaths(json)) > 1) > 0 from (select json from generateRandom('json JSON(DEFAULT PATH TYPE Int64, max_dynamic_paths = 1)', 1, 5, 2) limit 100);
select count(), countIf(length(JSONAllPaths(json)) > 1) > 0 from (select json from generateRandom('json JSON(DEFAULT PATH TYPE Nullable(Int64), max_dynamic_paths = 1)', 1, 5, 2) limit 100);

-- Values of non-typed paths inserted as a `Field` are converted to T like CAST, in dynamic paths and in shared data.
drop table if exists test_field_conversion;
create table test_field_conversion (json JSON(DEFAULT PATH TYPE String, max_dynamic_paths = 1)) engine=Memory;
insert into test_field_conversion settings input_format_values_interpret_expressions = 1 values (CAST('{"a" : 1, "b" : 2.5, "c" : [1, 2]}', 'JSON'));
select json, JSONDynamicPaths(json), JSONSharedDataPaths(json) from test_field_conversion;
drop table test_field_conversion;

-- A value skipped by type_json_skip_invalid_typed_paths doesn't take a slot of max_dynamic_paths.
select j, JSONDynamicPaths(j), JSONSharedDataPaths(j) from format(JSONEachRow, 'j JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE UInt8)', '{"j" : {"a" : "bad"}}\n{"j" : {"b" : 1}}') settings type_json_skip_invalid_typed_paths = 1;

-- Empty shared-data granule in Compact part with advanced shared data serialization (plain JSON and DPT).
drop table if exists test_empty_shared_granule;
create table test_empty_shared_granule (id UInt64, j1 JSON(max_dynamic_paths = 0), j2 JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Int64))
engine=MergeTree order by id
settings index_granularity = 2, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    write_marks_for_substreams_in_compact_parts = 0,
    object_shared_data_serialization_version = 'advanced',
    object_shared_data_serialization_version_for_zero_level_parts = 'advanced',
    object_shared_data_buckets_for_compact_part = 1;
insert into test_empty_shared_granule select number, if(number < 2, '{}', '{"a":1}'), if(number < 2, '{}', '{"a":1}') from numbers(4);
select id, j1, j2 from test_empty_shared_granule order by id;
drop table test_empty_shared_granule;

-- Skipping an unknown JSON(DEFAULT PATH TYPE T) column in RowBinaryWithNamesAndTypes with read_json_as_string=1.
select keep from format(RowBinaryWithNamesAndTypes, 'keep UInt8',
    unhex('02016a046b6565701d4a534f4e2844454641554c542050415448205459504520496e743634290555496e7438077b2261223a317d2a'))
settings input_format_skip_unknown_fields = 1, input_format_binary_read_json_as_string = 1;

-- empty() / notEmpty() on non-Nullable DEFAULT PATH TYPE when dynamic paths exist.
select toString(j), empty(j), notEmpty(j) from (select CAST(arrayJoin(['{"a":1}', '{}']) as JSON(DEFAULT PATH TYPE Int64)) as j);

-- Non-Nullable Enum with non-zero default enumerator (0 is invalid): missing paths read as first enumerator 'x' (1).
select j.missing, toInt8(j.missing) from (select CAST('{}' as JSON(DEFAULT PATH TYPE Enum8('x' = 1, 'y' = 2))) as j);
drop table if exists test_enum_dpt;
create table test_enum_dpt (id UInt64, j JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE Enum8('x' = 1, 'y' = 2)))
engine=MergeTree order by id settings min_bytes_for_wide_part = 0, object_shared_data_serialization_version = 'advanced', object_shared_data_serialization_version_for_zero_level_parts = 'advanced', object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_enum_dpt values (1, '{"a": "y", "b": "y"}'), (2, '{"a": "x", "b": "x"}'), (3, '{}');
select id, j, j.a, j.b, j.missing, empty(j), JSONAllPaths(j) from test_enum_dpt order by id;
drop table test_enum_dpt;
-- JSONEachRow missing field on non-zero default Enum + RowBinary valid zero-valued Enum when default is -1.
select toInt8(j.a) from format(JSONEachRow, 'j JSON(DEFAULT PATH TYPE Enum8(\'x\'=1, \'y\'=2))', '{"j":{"a":"y"}}\n{}');
select toString(j) from format(RowBinary, 'j JSON(DEFAULT PATH TYPE Enum8(\'minus\'=-1, \'zero\'=0))', unhex('01016100'));
-- Short-circuit if() expand + firstNonDefault on non-zero default Enum DPT.
select number, if(number % 2 = 0, CAST(concat('{"a": "y", "k', toString(number), '": "y"}'), 'JSON(DEFAULT PATH TYPE Enum8(\'x\'=1, \'y\'=2))'), CAST(concat('{"b": "z', toString(number), '"}'), 'JSON')) from numbers(4);
select firstNonDefault(CAST(if(number = 0, '{}', '{"a": "y"}'), 'JSON(DEFAULT PATH TYPE Enum8(\'x\'=1, \'y\'=2))'), CAST('{"b": "y"}', 'JSON(DEFAULT PATH TYPE Enum8(\'x\'=1, \'y\'=2))')) from numbers(2);
-- ALTER TABLE MODIFY COLUMN changing DEFAULT PATH TYPE must run a mutation even with enable_json_lazy_type_hints = 1.
drop table if exists test_alter_dpt;
create table test_alter_dpt (id UInt64, j JSON) engine = MergeTree order by id settings object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_alter_dpt values (1, '{"a": 42, "b": "not_a_number"}');
alter table test_alter_dpt modify column j JSON(DEFAULT PATH TYPE UInt64) settings enable_json_lazy_type_hints = 1, mutations_sync = 1; -- { serverError UNFINISHED }
drop table test_alter_dpt;
-- Types containing Nothing/Dynamic/Variant/Object are forbidden as DEFAULT PATH TYPE.
select CAST('{}', 'JSON(DEFAULT PATH TYPE Array(Dynamic))'); -- { serverError BAD_ARGUMENTS }
select CAST('{}', 'JSON(DEFAULT PATH TYPE Array(JSON))'); -- { serverError BAD_ARGUMENTS }
select CAST('{}', 'JSON(DEFAULT PATH TYPE Map(String, Dynamic))'); -- { serverError BAD_ARGUMENTS }
select CAST('{}', 'JSON(DEFAULT PATH TYPE Array(Variant(Int64, String)))'); -- { serverError BAD_ARGUMENTS }
select CAST('{}', 'JSON(DEFAULT PATH TYPE Tuple(Nothing))'); -- { serverError BAD_ARGUMENTS }
-- Casting between default-path types that compare equal via equals() (Bool vs UInt8) must still convert (both SELECT CAST and INSERT INTO / castColumn).
select toTypeName(x), JSONAllPathsWithTypes(x), toUInt8(x.a) from (select CAST(CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8)) as JSON(DEFAULT PATH TYPE Bool)) as x);
drop table if exists test_bool_dpt;
create table test_bool_dpt (j JSON(DEFAULT PATH TYPE Bool)) engine = Memory;
insert into test_bool_dpt select CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8));
select toTypeName(j), JSONAllPathsWithTypes(j), toUInt8(j.a) from test_bool_dpt;
drop table test_bool_dpt;
-- Unnamed Tuple default path type round-trips through JSON text and parameter-only CAST;
-- nested Tuple(Nullable(Int64), String) null-map subcolumn fills absent rows with 1.
select CAST(CAST('{"a":[1,"x"]}' as JSON(DEFAULT PATH TYPE Tuple(Int64, String))) as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Tuple(Int64, String)));
drop table if exists test_tuple_dpt;
create table test_tuple_dpt (id UInt64, j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Tuple(Nullable(Int64), String))) engine=MergeTree order by id settings min_bytes_for_wide_part=0, object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_tuple_dpt values (1, '{"a":[1,"x"]}'), (2, '{"a":[null,"y"]}'), (3, '{}');
select id, j.a, j.a.:`Tuple(Nullable(Int64), String)`.1, j.a.:`Tuple(Nullable(Int64), String)`.`1`.null from test_tuple_dpt order by id;
drop table test_tuple_dpt;
-- Adding SKIP or changing max_dynamic_paths must preserve full Decimal precision.
select j.a, x.a, y.a, j.a = x.a, j.a = y.a from (select CAST('{"a":"12345678901234567.89"}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))) as j, CAST(j as JSON(DEFAULT PATH TYPE Decimal(20, 2), SKIP ignored)) as x, CAST(j as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Decimal(20, 2))) as y);
-- DateTime / DateTime64 CAST must preserve exact UTC instant across timezones, DST fall-back, and user date_time format settings.
select j.a = x.a from (select CAST('{"a":"2024-05-06 01:02:03"}' as JSON(DEFAULT PATH TYPE DateTime('UTC'))) as j, CAST(j as JSON(DEFAULT PATH TYPE DateTime('UTC'), SKIP ignored)) as x) settings date_time_output_format = 'iso', date_time_input_format = 'basic';
select toUnixTimestamp(j.a) = toUnixTimestamp(x.a), toTypeName(x.a) from (select CAST('{"a":"2024-05-06 00:00:00"}' as JSON(DEFAULT PATH TYPE DateTime('UTC'))) as j, CAST(j as JSON(DEFAULT PATH TYPE DateTime('Asia/Shanghai'))) as x);
select toUnixTimestamp(j.a) = toUnixTimestamp(x.a) from (select CAST('{"a":1699164000}' as JSON(DEFAULT PATH TYPE DateTime('America/New_York'))) as j, CAST(j as JSON(DEFAULT PATH TYPE DateTime('America/New_York'), SKIP ignored)) as x);
-- LowCardinality(Nullable(String)) Compact part advanced shared data with empty granule (no extra DictionaryKeysPrefix mark).
drop table if exists test_dpt_lc_empty_granule;
create table test_dpt_lc_empty_granule (id UInt64, j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE LowCardinality(Nullable(String)))) engine = MergeTree order by id settings index_granularity = 2, object_shared_data_serialization_version = 'advanced', object_shared_data_serialization_version_for_zero_level_parts = 'map', object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_dpt_lc_empty_granule values (1, '{"a":"","b":"hi"}'), (2, '{}'), (3, '{}'), (4, '{}');
insert into test_dpt_lc_empty_granule values (5, '{"c":"yo","d":""}'), (6, '{}');
optimize table test_dpt_lc_empty_granule final;
select id, toString(j) from test_dpt_lc_empty_granule order by id;
drop table test_dpt_lc_empty_granule;
-- Lazy ALTER MODIFY COLUMN from UInt8 to Bool DPT must rewrite data instead of metadata-only.
drop table if exists test_alter_u8_bool;
create table test_alter_u8_bool (j JSON(DEFAULT PATH TYPE UInt8)) engine = MergeTree order by tuple() settings object_shared_data_buckets_for_wide_part = 1, object_shared_data_buckets_for_compact_part = 1;
insert into test_alter_u8_bool values ('{"a":2}');
alter table test_alter_u8_bool modify column j JSON(DEFAULT PATH TYPE Bool, b UInt8) settings enable_json_lazy_type_hints = 1, mutations_sync = 2;
select JSONAllPathsWithTypes(j), toUInt8(j.a) from test_alter_u8_bool;
drop table test_alter_u8_bool;
-- RowBinary duplicate path when first value is default(T) or NULL must behave identically for max_dynamic_paths=1 and 0.
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)', unhex('020161000000000000000001610100000000000000')) settings type_json_skip_duplicated_paths = 1;
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)', unhex('020161000000000000000001610100000000000000')) settings type_json_skip_duplicated_paths = 1;
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)', unhex('020161000000000000000001610100000000000000')) settings type_json_skip_duplicated_paths = 0; -- { serverError INCORRECT_DATA }
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Nullable(Int64))', unhex('020161010161000100000000000000')) settings type_json_skip_duplicated_paths = 1;
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Nullable(Int64))', unhex('020161010161000100000000000000')) settings type_json_skip_duplicated_paths = 1;
select toString(j) from format(RowBinary, 'j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Nullable(Int64))', unhex('020161010161000100000000000000')) settings type_json_skip_duplicated_paths = 0; -- { serverError INCORRECT_DATA }
-- Explicit DateTime typed paths must preserve exact UTC instant across SKIP and timezone casts with String default path type (both optimized and format+parse paths).
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('America/New_York'))) as j, CAST(j as JSON(DEFAULT PATH TYPE String, a DateTime('America/New_York'), SKIP ignored)) as x);
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('America/New_York'))) as j, CAST(j as JSON(DEFAULT PATH TYPE String, a DateTime('America/New_York'), SKIP ignored)) as x) settings json_use_optimized_type_conversion = 0;
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('UTC'))) as j, CAST(j as JSON(DEFAULT PATH TYPE String, a DateTime('Asia/Shanghai'))) as x);
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('UTC'))) as j, CAST(j as JSON(DEFAULT PATH TYPE String, a DateTime('Asia/Shanghai'))) as x) settings json_use_optimized_type_conversion = 0;
-- Same-default-path-type placement cast for Nullable and non-trivial Enum defaults.
select CAST(j as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Nullable(Int64))), CAST(j as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Nullable(Int64))) from (select CAST(s as JSON(max_dynamic_paths=10, DEFAULT PATH TYPE Nullable(Int64))) as j from values('s String', ('{"a":1}'), ('{"b":2}'), ('{"a":0,"b":3}'), ('{}')));
select CAST(j as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Enum8('x'=1, 'y'=2))) from (select CAST(s as JSON(max_dynamic_paths=10, DEFAULT PATH TYPE Enum8('x'=1, 'y'=2))) as j from values('s String', ('{"a":"y"}'), ('{"b":"y"}'), ('{"a":"x","b":"x"}')));
-- Removing DEFAULT PATH TYPE must preserve explicit DateTime instants and Decimal precision, and plain JSON inference matches upstream.
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('America/New_York'))) as j, CAST(j as JSON(a DateTime('America/New_York'))) as x);
select toUnixTimestamp(j.a), toUnixTimestamp(x.a) from (select CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE String, a DateTime('UTC'))) as j, CAST(j as JSON(a DateTime('Asia/Shanghai'))) as x);
select toUnixTimestamp(CAST(x.a as DateTime('UTC'))) from (select CAST(CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE DateTime('America/New_York'))) as JSON) as x);
select x.a from (select CAST(CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE DateTime('America/New_York'))) as JSON) as x) settings input_format_try_infer_datetimes = 0;
select j.a, x.a, j.a = x.a from (select CAST('{"a":"12345678901234567.89"}' as JSON(DEFAULT PATH TYPE String, a Decimal(20, 2))) as j, CAST(j as JSON(a Decimal(20, 2))) as x);
select CAST(CAST('{"a":"12345678901234567.89"}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))) as JSON(DEFAULT PATH TYPE String)).a;
-- Flattened duplicate paths where the first occurrence is default(T) or skipped invalid must behave identically across max_dynamic_paths=0 and 1.
select CAST('{"a.b":0,"a":{"b":1}}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 1;
select CAST('{"a.b":0,"a":{"b":1}}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 1;
select CAST('{"a.b":0,"a":{"b":1}}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 0; -- { serverError INCORRECT_DATA }
select CAST('{"a.b":0,"c":7,"a":{"b":1}}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 1;
select CAST('{"a.b":"bad","a":{"b":1}}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 1, type_json_skip_invalid_typed_paths = 1;
select CAST('{"a.b":"bad","a":{"b":1}}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) settings type_json_skip_duplicated_paths = 0, type_json_skip_invalid_typed_paths = 1; -- { serverError INCORRECT_DATA }
select CAST(s as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)) from values('s String', ('{"a.b":5}'), ('{"a.b":"bad","a":{"b":1}}')) settings type_json_skip_duplicated_paths = 1, type_json_skip_invalid_typed_paths = 1;
-- Direct same-default-path-type conversion promotes shared paths when max_dynamic_paths increases or SKIP frees a slot (matching format+parse).
select toString(x), JSONDynamicPaths(x), JSONSharedDataPaths(x) from (select CAST(CAST('{"a":1,"b":2}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE UInt64)) as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64)) as x);
select toString(x), JSONDynamicPaths(x), JSONSharedDataPaths(x) from (select CAST(CAST('{"a":1,"b":2}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64)) as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64, SKIP a)) as x);
-- VALUES expression evaluation without template deduction must delegate JSON conversions to column cast (preserving source path types, SKIP, and skip_invalid_typed_paths).
drop table if exists test_values_dt;
create table test_values_dt (j JSON(a DateTime('UTC'))) engine=Memory;
insert into test_values_dt settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":"1970-01-02"}' as JSON(a Date32)));
select j from test_values_dt;
drop table test_values_dt;
drop table if exists test_values_dpt_skip;
create table test_values_dpt_skip (j JSON(DEFAULT PATH TYPE Int64, SKIP a)) engine=Memory;
insert into test_values_dpt_skip settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":"bad","b":1}' as JSON));
select j from test_values_dpt_skip;
drop table test_values_dpt_skip;
drop table if exists test_values_dpt_skip_invalid;
create table test_values_dpt_skip_invalid (j JSON(DEFAULT PATH TYPE Int64)) engine=Memory;
insert into test_values_dpt_skip_invalid settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0, type_json_skip_invalid_typed_paths=1 values (CAST('{"a":"bad","b":2}' as JSON));
select j from test_values_dpt_skip_invalid;
drop table test_values_dpt_skip_invalid;
drop table if exists test_values_dpt_cast;
create table test_values_dpt_cast (j JSON(DEFAULT PATH TYPE String)) engine=Memory;
insert into test_values_dpt_cast settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":1}' as JSON));
select j from test_values_dpt_cast;
drop table test_values_dpt_cast;
-- Subcolumn reads of non-Nullable DEFAULT PATH TYPE with string_serialization_version = 'with_size_stream' and nested version propagation.
drop table if exists test_dpt_with_size_stream;
create table test_dpt_with_size_stream (id UInt64, js JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String), jt JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Tuple(Nullable(Int64), String))) engine=MergeTree order by id settings min_bytes_for_wide_part=0, string_serialization_version='with_size_stream', propagate_types_serialization_versions_to_nested_types=1, object_shared_data_buckets_for_wide_part=1, object_shared_data_buckets_for_compact_part=1;
insert into test_dpt_with_size_stream values (1, '{"a":"hello","b":"world"}', '{"a":[1,"x"],"b":[2,"y"]}'), (2, '{}', '{}');
select id, js.a, js.b, jt.a, jt.b from test_dpt_with_size_stream order by id;
drop table test_dpt_with_size_stream;
-- values() table function must apply schema-aware JSON conversion (coercion, range checking, Bool normalization, SKIP, skip_invalid_typed_paths, and nested containers) across both dynamic and shared paths.
select j, j.a, j.b from values('j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String)', CAST('{"a":1,"b":2}' as JSON(max_dynamic_paths=1)));
select j, j.a, j.b from values('j JSON(max_dynamic_paths=0, DEFAULT PATH TYPE String)', CAST('{"a":1,"b":2}' as JSON(max_dynamic_paths=1)));
select j from values('j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8)', CAST('{"a":256}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64))); -- { serverError INCORRECT_DATA }
select j from values('j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8)', CAST('{"a":1,"b":256}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64))); -- { serverError INCORRECT_DATA }
select j from values('j JSON(max_dynamic_paths=0, DEFAULT PATH TYPE UInt8)', CAST('{"a":256}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64))); -- { serverError INCORRECT_DATA }
select j, j.a, j.b, CAST(j.a as UInt8), CAST(j.b as UInt8) from values('j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)', CAST('{"a":2,"b":2}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8)));
select j, j.a, j.b, CAST(j.a as UInt8), CAST(j.b as UInt8) from values('j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)', CAST('{"a":2,"b":0}' as JSON(max_dynamic_paths=1)));
select j from values('j JSON(DEFAULT PATH TYPE Int64, SKIP a)', CAST('{"a":"bad","b":1}' as JSON));
select j from values('j JSON(DEFAULT PATH TYPE Int64)', CAST('{"a":"bad","b":2}' as JSON)) settings type_json_skip_invalid_typed_paths = 1;
select j from values('j JSON(a DateTime(\'UTC\'))', CAST('{"a":"1970-01-02"}' as JSON(a Date32)));
select id, j from values('id UInt64, j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String)', (1, CAST('{"a":1,"b":2}' as JSON)));
select arr from values('arr Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String))', [CAST('{"a":1,"b":2}' as JSON)]);
select arr from values('arr Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8))', [CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64))]); -- { serverError INCORRECT_DATA }
select j from values('j JSON(DEFAULT PATH TYPE UInt8)', 1); -- { serverError TYPE_MISMATCH }
select j from values('j JSON(DEFAULT PATH TYPE String)', CAST(CAST('{"a":1}' as JSON) as Dynamic));
select j from values('j JSON(DEFAULT PATH TYPE UInt8)', CAST(CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64)) as Dynamic)); -- { serverError INCORRECT_DATA }
select v from values('v Variant(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String), UInt8)', CAST('{"a":1,"b":2}' as JSON), 5);
select v from values('v Variant(JSON(DEFAULT PATH TYPE UInt8), UInt8)', CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64))); -- { serverError TYPE_MISMATCH }
select m from values('m Map(String, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String))', map('k', CAST('{"a":1,"b":2}' as JSON)));
select m from values('m Map(String, JSON(DEFAULT PATH TYPE UInt8))', map('k', CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64)))); -- { serverError INCORRECT_DATA }
select t from values('t Tuple(UInt8, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String))', (1, CAST('{"a":1,"b":2}' as JSON)));
-- Variant containing nested JSON containers must apply schema-aware conversion and Bool normalization.
select arrayMap(x -> (toUInt8(x.a), toUInt8(x.b)), variantElement(v, 'Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))')) from values('v Variant(Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)), UInt8)', [CAST('{"a":2,"b":2}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8))]);
select toUInt8(tupleElement(variantElement(v, 'Tuple(UInt8, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))'), 2).a), toUInt8(tupleElement(variantElement(v, 'Tuple(UInt8, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))'), 2).b) from values('v Variant(Tuple(UInt8, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)), UInt8)', (1, CAST('{"a":2,"b":2}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8))));
select toUInt8(variantElement(v, 'Map(String, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))')['k'].a), toUInt8(variantElement(v, 'Map(String, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))')['k'].b) from values('v Variant(Map(String, JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)), UInt8)', map('k', CAST('{"a":2,"b":2}' as JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8))));
select v from values('v Variant(Array(JSON(DEFAULT PATH TYPE UInt8)), UInt8)', [CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64))]); -- { serverError TYPE_MISMATCH }
select variantType(v) from values('v Variant(Array(JSON(DEFAULT PATH TYPE UInt8)), Array(JSON(DEFAULT PATH TYPE UInt64)))', [CAST('{"a":1}' as JSON(DEFAULT PATH TYPE UInt64))]) settings allow_suspicious_variant_types = 1;
select v, variantType(v) from values('v Variant(JSON(DEFAULT PATH TYPE Bool), String)', 'hello', CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8)));
-- Dynamic target preserves JSON(DEFAULT PATH TYPE ...) schema.
select d, dynamicType(d) from values('d Dynamic', CAST('{"a":true}' as JSON(DEFAULT PATH TYPE Bool)));
-- INSERT VALUES with expression template deduction disabled preserves dynamic-path types (e.g. Date32) and Variant(Array(JSON)) Bool normalization.
drop table if exists test_dpt_values_dyn;
create table test_dpt_values_dyn (j JSON(DEFAULT PATH TYPE DateTime('UTC'))) engine=Memory;
insert into test_dpt_values_dyn settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST(CAST('{"a":"2024-01-01"}' as JSON(a Date32)) as JSON));
select j from test_dpt_values_dyn;
drop table test_dpt_values_dyn;
drop table if exists test_dpt_values_var;
create table test_dpt_values_var (v Variant(Array(JSON(DEFAULT PATH TYPE Bool)), UInt8)) engine=Memory;
insert into test_dpt_values_var settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values ([CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8))]);
select arrayMap(x -> toUInt8(x.a), variantElement(v, 'Array(JSON(DEFAULT PATH TYPE Bool))')) from test_dpt_values_var;
drop table test_dpt_values_var;
-- Field-only callers such as groupArrayInsertAt reject out-of-range DEFAULT PATH TYPE values.
select groupArrayInsertAt(CAST('{"a":256}' as JSON(DEFAULT PATH TYPE UInt64)))(CAST('{"a":1}' as JSON(DEFAULT PATH TYPE UInt8)), 1); -- { serverError CANNOT_CONVERT_TYPE }
-- replaceNestedTypesInPair preserves DEFAULT PATH TYPE across JOIN bool-key normalization and UNION ALL timezone adoption.
drop table if exists test_dpt_join_bool1;
drop table if exists test_dpt_join_bool2;
create table test_dpt_join_bool1 (j JSON(a Bool, DEFAULT PATH TYPE UInt8)) engine=Memory;
create table test_dpt_join_bool2 (j JSON(a UInt8, DEFAULT PATH TYPE UInt8)) engine=Memory;
insert into test_dpt_join_bool1 values ('{"a":true,"b":1}');
insert into test_dpt_join_bool2 values ('{"a":1,"b":1}'), ('{"a":2,"b":1}');
select l.j, r.j from test_dpt_join_bool1 as l join test_dpt_join_bool2 as r on l.j = r.j;
drop table test_dpt_join_bool1;
drop table test_dpt_join_bool2;
-- Variant with String sorting before Tuple(..., JSON) must pick Tuple(..., JSON), and non-Object scalar into Variant(JSON, String, UInt64) must pick UInt64.
select variantType(v), toUInt8(tupleElement(variantElement(v, 'Tuple(UInt8, JSON(DEFAULT PATH TYPE Bool))'), 2).a) from values('v Variant(String, Tuple(UInt8, JSON(DEFAULT PATH TYPE Bool)))', (1, CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8))));
select v, variantType(v) from values('v Variant(JSON(DEFAULT PATH TYPE Bool), String, UInt64)', toUInt16(5));
-- Non-Object INSERT VALUES preserves Bool literal tags into String columns.
drop table if exists test_dpt_values_bool_str;
create table test_dpt_values_bool_str (s String) engine=Memory;
insert into test_dpt_values_bool_str settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (true), (false);
select s from test_dpt_values_bool_str order by s;
drop table test_dpt_values_bool_str;
-- SKIP REGEXP honors type_json_use_partial_match_to_skip_paths_by_regexp = 0 in values() and anchors in Field-only callers.
select j from values('j JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP \'a\')', CAST('{"a":1,"ab":2}' as JSON(DEFAULT PATH TYPE Int64))) settings type_json_use_partial_match_to_skip_paths_by_regexp = 0;
select groupArrayInsertAt(CAST('{"a":1,"ab":2}' as JSON(DEFAULT PATH TYPE Int64)))(CAST('{"a":3}' as JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP '^a$')), 1);
-- Variant selection prefers lossless JSON alternatives (direct, nested in Array, and shared data) instead of rounding integers to Float64 or clamping 2 to Bool.
select variantType(v), toString(v) from values('v Variant(JSON(DEFAULT PATH TYPE Float64), JSON(DEFAULT PATH TYPE UInt64))', CAST('{"a":9007199254740993}' as JSON(DEFAULT PATH TYPE Int64))) settings allow_suspicious_variant_types = 1;
select variantType(v), toString(v) from values('v Variant(JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Float64), JSON(max_dynamic_paths=0, DEFAULT PATH TYPE UInt64))', CAST('{"a":9007199254740993}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Int64))) settings allow_suspicious_variant_types = 1;
select variantType(v), toString(v) from values('v Variant(JSON(DEFAULT PATH TYPE Float64), JSON(DEFAULT PATH TYPE UInt64))', CAST('{"a":9007199254740993}' as JSON(max_dynamic_paths=0))) settings allow_suspicious_variant_types = 1;
select variantType(v), toString(v) from values('v Variant(Array(JSON(DEFAULT PATH TYPE Float64)), Array(JSON(DEFAULT PATH TYPE UInt64)))', [CAST('{"a":9007199254740993}' as JSON(DEFAULT PATH TYPE Int64))]) settings allow_suspicious_variant_types = 1;
select variantType(v), toString(v) from values('v Variant(JSON(DEFAULT PATH TYPE Bool), JSON(DEFAULT PATH TYPE UInt16))', CAST('{"a":2}' as JSON(DEFAULT PATH TYPE UInt8))) settings allow_suspicious_variant_types = 1;
select j from values('j JSON(DEFAULT PATH TYPE Float64)', CAST('{"a":9007199254740993}' as JSON(DEFAULT PATH TYPE Int64)));
-- Strict Variant selection rejects precision-losing plain JSON inference (e.g. Decimal -> Float64) in favor of an exact Decimal alternative, including INSERT VALUES without template deduction and shared data paths.
drop table if exists test_dpt_values_var_dec;
create table test_dpt_values_var_dec (v Variant(JSON, JSON(DEFAULT PATH TYPE Decimal(21, 2)))) engine=Memory settings allow_suspicious_variant_types = 1;
insert into test_dpt_values_var_dec settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":"12345678901234567.89"}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))));
select variantType(v), toString(v) from test_dpt_values_var_dec;
drop table test_dpt_values_var_dec;
drop table if exists test_dpt_values_var_dec_shared;
create table test_dpt_values_var_dec_shared (v Variant(JSON(max_dynamic_paths=0), JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Decimal(21, 2)))) engine=Memory settings allow_suspicious_variant_types = 1;
insert into test_dpt_values_var_dec_shared settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":"12345678901234567.89"}' as JSON(max_dynamic_paths=0, DEFAULT PATH TYPE Decimal(20, 2))));
select variantType(v), toString(v) from test_dpt_values_var_dec_shared;
drop table test_dpt_values_var_dec_shared;
select variantType(v), toString(v) from values('v Variant(JSON, UInt8)', CAST('{"a":"12345678901234567.89"}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))));
-- Ordinary Variant alternatives (such as String in Variant(String, UInt8)) stay reachable for JSON and Array(JSON) sources.
select variantType(v) from values('v Variant(String, UInt8)', CAST('{"a":1}' as JSON));
select variantType(v) from values('v Variant(String, UInt8)', [CAST('{"a":1}' as JSON)]);
-- Nested DEFAULT PATH TYPE Decimal widening preserves exact precision in CAST (direct nested JSON and Array(JSON)).
select j.a.b, x.a.b, j.a.b = x.a.b from (select CAST('{"a":{"b":"12345678901234567.89"}}' as JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2)))) as j, CAST(j as JSON(a JSON(DEFAULT PATH TYPE Decimal(21, 2)))) as x);
select j.a[1].b, x.a[1].b, j.a[1].b = x.a[1].b from (select CAST('{"a":[{"b":"12345678901234567.89"}]}' as JSON(a Array(JSON(DEFAULT PATH TYPE Decimal(20, 2))))) as j, CAST(j as JSON(a Array(JSON(DEFAULT PATH TYPE Decimal(21, 2))))) as x);
-- Unrelated nested DEFAULT PATH TYPE String does not perturb top-level Dynamic Decimal inference or DateTime instant preservation.
select dynamicType(CAST(CAST('{"b":"12.34"}' as JSON(DEFAULT PATH TYPE Decimal(10, 2))) as JSON(x JSON(DEFAULT PATH TYPE String))).b);
select toUnixTimestamp(CAST(CAST('{"t":"2024-01-01 00:00:00"}' as JSON(DEFAULT PATH TYPE DateTime('Asia/Tokyo'))) as JSON(x JSON(DEFAULT PATH TYPE String))).t::DateTime('UTC')) = toUnixTimestamp(CAST('2024-01-01 00:00:00' as DateTime('Asia/Tokyo')));
-- Strict Variant selection validates flattened descendants of nested JSON paths and selects the exact alternative in INSERT VALUES without template deduction.
drop table if exists test_dpt_values_var_nested_dec;
create table test_dpt_values_var_nested_dec (v Variant(JSON, JSON(DEFAULT PATH TYPE String, a JSON(DEFAULT PATH TYPE Decimal(20, 2))))) engine=Memory settings allow_suspicious_variant_types = 1;
insert into test_dpt_values_var_nested_dec settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST('{"a":{"b":"12345678901234567.89"}}' as JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2)))));
select variantType(v), toString(v) from test_dpt_values_var_nested_dec;
drop table test_dpt_values_var_nested_dec;
-- values() parses a plain JSON string value into a DEFAULT PATH TYPE DateTime instead of reading it as a number.
select j from values('j JSON(DEFAULT PATH TYPE DateTime(\'UTC\'))', CAST('{"a":"2024-01-01"}' as JSON));
-- Variant selection honors SKIP and typed paths of JSON alternatives.
select variantType(v), toString(v) from values('v Variant(JSON(SKIP a), JSON(a UInt8))', CAST('{"a":0}' as JSON(a UInt16))) settings allow_suspicious_variant_types = 1;
-- INSERT VALUES without template deduction: a typed NULL into Nullable(JSON(DEFAULT PATH TYPE ...)) is NULL.
drop table if exists test_dpt_values_nullable;
create table test_dpt_values_nullable (j Nullable(JSON(DEFAULT PATH TYPE Int64))) engine=Memory;
insert into test_dpt_values_nullable settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (CAST(NULL as Nullable(Int32)));
select j, j is null from test_dpt_values_nullable;
drop table test_dpt_values_nullable;
-- INSERT VALUES without template deduction: String expressions stay String in Variant(String, JSON) and in a Variant
-- inside a type with dynamic structure (no `cast_string_to_variant_use_inference`).
drop table if exists test_dpt_values_var_str;
create table test_dpt_values_var_str (v Variant(String, JSON)) engine=Memory;
insert into test_dpt_values_var_str settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (concat('{', '"a":1}')), (concat('NU', 'LL'));
select v, variantType(v) from test_dpt_values_var_str order by toString(v);
drop table test_dpt_values_var_str;
drop table if exists test_dpt_values_tuple_var_str;
create table test_dpt_values_tuple_var_str (t Tuple(Variant(String, UInt64), Dynamic)) engine=Memory;
insert into test_dpt_values_tuple_var_str settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values (tuple(concat('1', ''), 2));
select t, variantType(t.1), dynamicType(t.2) from test_dpt_values_tuple_var_str;
drop table test_dpt_values_tuple_var_str;
-- INSERT VALUES without template deduction: a Bool literal is still rejected for the Date element of Tuple(Date, Dynamic).
drop table if exists test_dpt_values_tuple_bool;
create table test_dpt_values_tuple_bool (t Tuple(Date, Dynamic)) engine=Memory;
insert into test_dpt_values_tuple_bool settings input_format_values_interpret_expressions=1, input_format_values_deduce_templates_of_expressions=0 values ((true, 1)); -- { error TYPE_MISMATCH }
drop table test_dpt_values_tuple_bool;
-- Parquet variant: reading into a top-level JSON with DEFAULT PATH TYPE is not supported yet, while nested ones are
-- decoded as plain JSON and cast, so their values are validated.
insert into function file(concat(currentDatabase(), '_05338_variant.parquet'), 'Parquet') select '{"a":{"b":1}}'::JSON::Dynamic as v1, '{"a":{"b":"str"}}'::JSON::Dynamic as v2 settings engine_file_truncate_on_insert = 1, output_format_parquet_use_custom_encoder = 1;
select v1 from file(concat(currentDatabase(), '_05338_variant.parquet'), 'Parquet', 'v1 JSON(DEFAULT PATH TYPE Int64)') settings input_format_parquet_use_native_reader_v3 = 1; -- { serverError NOT_IMPLEMENTED }
select v1, toTypeName(v1.a.b) from file(concat(currentDatabase(), '_05338_variant.parquet'), 'Parquet', 'v1 JSON(a JSON(DEFAULT PATH TYPE Int64))') settings input_format_parquet_use_native_reader_v3 = 1;
select v2 from file(concat(currentDatabase(), '_05338_variant.parquet'), 'Parquet', 'v2 JSON(a JSON(DEFAULT PATH TYPE Int64))') settings input_format_parquet_use_native_reader_v3 = 1; -- { serverError INCORRECT_DATA }
-- Type hints on DEFAULT PATH TYPE resolve aliases and whitespace-equivalent spellings, preserving nested subcolumns.
select j.a.:`Decimal(10,2)`, toTypeName(j.a.:`Decimal(10,2)`) from (select CAST('{"a":1.25}' as JSON(DEFAULT PATH TYPE Decimal(10, 2))) as j);
select j.a.:`INTEGER`, j.a.:`Nullable(INTEGER)`, toTypeName(j.a.:`INTEGER`) from (select CAST('{"a":42}' as JSON(DEFAULT PATH TYPE Int32)) as j);
select j.a.:`Tuple(Int64,String)`, j.a.:`Tuple(Int64,String)`.1, j.a.:`Tuple(Int64,String)`.2 from (select CAST('{"a":[7,"ok"]}' as JSON(DEFAULT PATH TYPE Tuple(Int64, String))) as j);
-- DataTypeObject::shouldSkipPath matches ancestor prefixes of SKIP REGEXP just like the parser and CAST.
select groupArrayInsertAt(CAST('{"a":{"b":1},"c":2}' as JSON))(CAST('{"c":3}' as JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP '^a$')), 1);
select groupArrayInsertAt(CAST('{"a":{"b":"bad"},"c":2}' as JSON))(CAST('{"c":3}' as JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP '^a$')), 1);
select j from values('j JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP \'a\')', CAST('{"a":{"b":1},"ab":2}' as JSON)) settings type_json_use_partial_match_to_skip_paths_by_regexp = 0;
-- Per-path round-trip formatting: DateTime -> String stays Simple even when a sibling typed path is DateTime,
-- Decimal -> Dynamic stays Float64 even when a sibling typed path is Decimal, and nested/Array/Dynamic/Tuple cases preserve precision & instants.
select j.a, j.b from (select CAST(CAST('{"a":"2020-01-01 08:00:00","b":"2020-01-01 08:00:00"}' as JSON(a DateTime('Asia/Shanghai'), b DateTime('Asia/Shanghai'))) as JSON(a DateTime('Asia/Shanghai'), DEFAULT PATH TYPE String)) as j);
select j.a, dynamicType(j.b), j.b from (select CAST(CAST('{"a":"12345678901234567.89","b":"2.5"}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))) as JSON(a Decimal(20, 2))) as j);
select CAST(CAST('{"a":{"b":"12345678901234567.89"}}' as JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2)))) as JSON(`a.b` Decimal(20, 2))).a.b;
select CAST(CAST('{"a":["12345678901234567.89"]}' as JSON(DEFAULT PATH TYPE Array(Decimal(20, 2)))) as JSON(DEFAULT PATH TYPE Array(String))).a;
select toUnixTimestamp(CAST(CAST('{"a":1730615400}' as JSON(DEFAULT PATH TYPE DateTime('America/New_York'))) as JSON(a Dynamic)).a::DateTime('UTC'));
select toUnixTimestamp(CAST(CAST('{"a":{"b":"2024-01-01 00:00:00"}}' as JSON(DEFAULT PATH TYPE String, a JSON(DEFAULT PATH TYPE DateTime('Asia/Tokyo')))) as JSON(a JSON)).a.b::DateTime('UTC')) = toUnixTimestamp(CAST('2024-01-01 00:00:00' as DateTime('Asia/Tokyo')));
select CAST(CAST(tuple(toDecimal128('12345678901234567.89', 2)) as Tuple(a Decimal(20, 2))) as JSON(DEFAULT PATH TYPE String)).a;
-- Recursive destination-aware formatting preserves per-leaf target types across nested JSON, Tuple, Map, Array(JSON), and Variant(Float64, String).
select j.a.b, dynamicType(j.a.c), j.a.c from (select CAST(CAST('{"a":{"b":"12345678901234567.89","c":"2.5"}}' as JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2)))) as JSON(`a.b` Decimal(20, 2))) as j);
select j.a.b, j.a.c from (select CAST(CAST('{"a":{"b":"2020-01-01 08:00:00","c":"2020-01-01 08:00:00"}}' as JSON(a JSON(b DateTime('Asia/Shanghai'), c DateTime('Asia/Shanghai')))) as JSON(`a.b` DateTime('Asia/Shanghai'), DEFAULT PATH TYPE String)) as j);
select j.a.b, dynamicType(j.a.c), j.a.c from (select CAST(CAST('{"a":{"b":"12345678901234567.89","c":"2.5"}}' as JSON(DEFAULT PATH TYPE Decimal(20, 2))) as JSON(a JSON(b Decimal(20, 2)))) as j);
select j.a[1].b, dynamicType(j.a[1].c), j.a[1].c from (select CAST(CAST('{"a":[{"b":"12345678901234567.89","c":"2.5"}]}' as JSON(a Array(JSON(DEFAULT PATH TYPE Decimal(20, 2))))) as JSON(a Array(JSON(b Decimal(20, 2))))) as j);
select j.b, dynamicType(j.c), j.c from (select CAST(CAST(tuple(toDecimal128('12345678901234567.89', 2), toDecimal128('2.50', 2)) as Tuple(b Decimal(20, 2), c Decimal(10, 2))) as JSON(b Decimal(20, 2), x JSON(DEFAULT PATH TYPE String))) as j);
select j.b, dynamicType(j.c), j.c from (select CAST(map('b', toDecimal128('12345678901234567.89', 2), 'c', toDecimal128('2.50', 2)) as JSON(b Decimal(20, 2), x JSON(DEFAULT PATH TYPE String))) as j);
select variantType(j.a), j.a from (select CAST(CAST('{"a":"2.5"}' as JSON(DEFAULT PATH TYPE Decimal(10, 2))) as JSON(a Variant(Float64, String))) as j);
select CAST(CAST('{"a":{"b":"2020-01-01 08:00:00"}}' as JSON(DEFAULT PATH TYPE DateTime('Asia/Shanghai'))) as JSON(a String)).a;
select CAST(CAST('{"a":[["12345678901234567.89"]]}' as JSON(DEFAULT PATH TYPE Array(Array(Decimal(20, 2))))) as JSON(a Array(Array(Decimal(20, 2))))).a;
select CAST(CAST('{"a":["12345678901234567.89","2.5"]}' as JSON(DEFAULT PATH TYPE Array(Decimal(20, 2)))) as JSON(a Variant(Tuple(Decimal(20, 2), Float64), Int64))).a;
