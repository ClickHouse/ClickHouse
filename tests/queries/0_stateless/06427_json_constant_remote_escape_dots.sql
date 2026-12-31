-- Tags: distributed

SET prefer_localhost_replica = 0, serialize_query_plan = 0;
SET json_type_escape_dots_in_keys = 1;

SELECT toString('{"a.b":1,"c":2,"d%25e":3}'::JSON);
SELECT toString(materialize('{"a.b":1,"c":2,"d%25e":3}'::JSON)) AS s
FROM remote('127.0.0.1', system.one) ORDER BY s;

-- A literal dot, a path separator and the literal escape sequence must stay distinct.
WITH materialize('{"a.b":1,"a":{"b":2},"a%2Eb":3}'::JSON) AS j
SELECT JSONExtractInt(j, 'a.b') AS dotted, JSONExtractInt(j, 'a', 'b'), JSONExtractInt(j, 'a%2Eb')
FROM remote('127.0.0.1', system.one) ORDER BY dotted;

-- The dynamic paths of each array element are absent from the other.
WITH materialize(['{"x":{"y.z":4,"p%252E":5}}'::JSON, '{"x":7}'::JSON]) AS arr
SELECT toString(arr[1]) AS s, toString(arr[2])
FROM remote('127.0.0.1', system.one) ORDER BY s;

-- Both typed paths exist even when the scalar takes its default value.
WITH materialize('{"a":{"b":43}}'::JSON(a UInt32, `a.b` UInt32)) AS j
SELECT j.a AS scalar_value, j.a.b AS nested_value
FROM remote('127.0.0.1', system.one) ORDER BY scalar_value
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

-- Also check the scalar with a default-valued descendant under the default settings.
WITH materialize('{"a":7}'::JSON(a UInt32, `a.b` UInt32)) AS j
SELECT j.a AS v, j.a.b FROM remote('127.0.0.1', system.one) ORDER BY v;

-- The shard must not receive duplicate keys for a missing typed descendant.
WITH materialize('{"a":7}'::JSON(a UInt32, `a.b` UInt32)) AS j
SELECT j.a AS v, j.a.b FROM remote('127.0.0.1', system.one) ORDER BY v
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0;

-- The declared default of the descendant is not the integer zero.
WITH materialize('{"a":7}'::JSON(a UInt32, `a.b` Enum8('unset' = 1, 'set' = 2))) AS j
SELECT j.a AS v, toInt8(j.a.b) FROM remote('127.0.0.1', system.one) ORDER BY v
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0;

-- An escaped literal dot must remain distinct from the default-valued descendant.
WITH materialize('{"a":7,"a.b":9}'::JSON(a UInt32, `a.b` UInt32)) AS j
SELECT j.a AS v, j.a.b, JSONExtractInt(j, 'a.b')
FROM remote('127.0.0.1', system.one) ORDER BY v
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0;

-- With duplicates enabled, both non-default values must survive.
WITH materialize('{"a":7,"a":{"b":43}}'::JSON(a UInt32, `a.b` UInt32)) AS j
SELECT j.a AS v, j.a.b FROM remote('127.0.0.1', system.one) ORDER BY v
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1;

-- The typed timestamp is in a DST overlap. The inferred timestamp must remain a date-time.
WITH materialize('{"t":1698541800,"d":"2024-01-15 12:30:45.123"}'::JSON(t DateTime('Europe/Berlin'))) AS j
SELECT toUnixTimestamp(j.t) AS ts, startsWith(dynamicType(j.d), 'DateTime')
FROM remote('127.0.0.1', system.one) ORDER BY ts
SETTINGS input_format_try_infer_datetimes = 1;

-- A dynamic sibling must not change how a declared timestamp is written.
WITH materialize('{"x":[1698541800,1]}'::JSON(x Tuple(DateTime('Europe/Berlin'), Dynamic))) AS j
SELECT toUnixTimestamp(tupleElement(j.x, 1)) AS v FROM remote('127.0.0.1', system.one) ORDER BY v;

-- Typed values must not round through a floating-point JSON token.
WITH materialize('{"t":"2024-01-15 12:30:45.123456789","d":"123456789012345678.123456789"}'::JSON(t DateTime64(9, 'UTC'), d Decimal(36, 9))) AS j
SELECT toString(j.t) AS ts, toString(j.d) FROM remote('127.0.0.1', system.one) ORDER BY ts;

-- A declared JSON alternative must restore the default descendant without duplicate keys.
WITH
    materialize('{"x":{"a":7}}'::JSON(x Variant(JSON(a UInt32, `a.b` UInt32), Array(UInt8)))) AS j,
    variantElement(j.x, 'JSON(a UInt32, `a.b` UInt32)') AS obj
SELECT getSubcolumn(obj, 'a') AS v, getSubcolumn(obj, 'a.b')
FROM remote('127.0.0.1', system.one) ORDER BY v
SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0;

-- Keep named tuples distinct from maps with the same keys and values.
WITH materialize('{"x":[7],"y":{"a":7}}'::JSON(
    x Variant(Tuple(a UInt64), Map(String, UInt64)),
    y Variant(Tuple(a UInt64), Map(String, UInt64)))) AS j
SELECT variantType(j.x) AS t, toString(j.x), variantType(j.y), toString(j.y)
FROM remote('127.0.0.1', system.one) ORDER BY t;

WITH materialize('{"x":[[7]],"y":[{"a":7}]}'::JSON(
    x Variant(Array(Tuple(a UInt64)), Array(Map(String, UInt64))),
    y Variant(Array(Tuple(a UInt64)), Array(Map(String, UInt64))))) AS j
SELECT variantType(j.x) AS t, toString(j.x), variantType(j.y), toString(j.y)
FROM remote('127.0.0.1', system.one) ORDER BY t;

-- Unix seconds would select the UInt64 alternative before DateTime.
WITH materialize('{"t":"2024-01-15 12:30:45"}'::JSON(t Variant(DateTime('UTC'), UInt64))) AS j
SELECT toString(j.t) AS v, startsWith(toString(variantType(j.t)), 'DateTime')
FROM remote('127.0.0.1', system.one) ORDER BY v;

-- Four-digit Unix seconds must not be parsed as a year.
WITH materialize('{"t":1234.125}'::JSON(t DateTime64(3, 'UTC'))) AS j
SELECT toString(j.t) AS ts
FROM remote('127.0.0.1', system.one)
ORDER BY ts SETTINGS date_time_input_format = 'basic';

-- Check signed and short timestamps, the nine-digit seconds boundary and modern nanoseconds.
WITH materialize('{"t":["1970-01-15 06:56:07.125","1969-01-15 06:56:07.123456789","1969-12-31 23:59:59.999999999","1973-03-03 09:46:39.999999999","1973-03-03 09:46:40.000000001","2024-01-15 12:30:45.123456789"]}'::JSON(t Array(DateTime64(9, 'UTC')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Nano(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'basic';

WITH materialize('{"t":["1970-01-15 06:56:07.125","1969-01-15 06:56:07.123456789","1969-12-31 23:59:59.999999999","1973-03-03 09:46:39.999999999","1973-03-03 09:46:40.000000001","2024-01-15 12:30:45.123456789"]}'::JSON(t Array(DateTime64(9, 'UTC')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Nano(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort';

WITH materialize('{"t":["1970-01-15 06:56:07.125","1969-01-15 06:56:07.123456789","1969-12-31 23:59:59.999999999","1973-03-03 09:46:39.999999999","1973-03-03 09:46:40.000000001","2024-01-15 12:30:45.123456789"]}'::JSON(t Array(DateTime64(9, 'UTC')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Nano(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort_us';

-- Both instants are 01:30 in New York. A local date string cannot distinguish them.
WITH materialize('{"t":["0057735000.123456789","0057738600.123456789"]}'::JSON(t Array(DateTime64(9, 'America/New_York')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Nano(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort';

-- The two 1969 occurrences of 01:30 in New York have different UTC offsets.
-- Also cover a short whole part, a negative fraction with zero whole seconds and a positive fraction.
WITH materialize('{"t":[-5768999.875,-5765399.875,-123.125,-0.001,0.125]}'::JSON(t Array(DateTime64(3, 'America/New_York')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Milli(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'basic';

WITH materialize('{"t":[-5768999.875,-5765399.875,-123.125,-0.001,0.125]}'::JSON(t Array(DateTime64(3, 'America/New_York')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Milli(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort';

WITH materialize('{"t":[-5768999.875,-5765399.875,-123.125,-0.001,0.125]}'::JSON(t Array(DateTime64(3, 'America/New_York')))) AS j
SELECT arrayMap(x -> toUnixTimestamp64Milli(x), j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort_us';

-- A positive local offset puts this pre-epoch instant on January 1.
WITH materialize('{"t":"1970-01-01 05:29:59.999999999"}'::JSON(t DateTime64(9, 'Asia/Kolkata'))) AS j
SELECT toUnixTimestamp64Nano(j.t) AS ticks
FROM remote('127.0.0.1', system.one) ORDER BY ticks
SETTINGS date_time_input_format = 'best_effort_us';

-- The pushed filter must retain the later instant on both shards.
SELECT count()
FROM (SELECT dummy FROM remote('127.0.0.{1,2}', system.one))
WHERE toUnixTimestamp64Milli(getSubcolumn(if(dummy = 0,
    '{"t":-5765399.875}'::JSON(t DateTime64(3, 'America/New_York')),
    '{}'::JSON(t DateTime64(3, 'America/New_York'))), 't')) = -5765399875
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1, date_time_input_format = 'best_effort';

-- An integral float must not turn into an integer when inferred by the shard.
WITH materialize('{"v":1.0}'::JSON) AS j
SELECT dynamicType(j.v) AS t FROM remote('127.0.0.1', system.one) ORDER BY t;

-- Nested objects in typed arrays still have inferred fields.
WITH materialize('{"items":[{"d":"2024-01-15 12:30:45.123"}]}'::JSON(items Array(JSON))) AS j
SELECT startsWith(dynamicType(getSubcolumn(j.items[1], 'd')), 'DateTime') AS ok
FROM remote('127.0.0.1', system.one) ORDER BY ok
SETTINGS input_format_try_infer_datetimes = 1;

WITH materialize('{"items":["2024-01-15 12:30:45.123"]}'::JSON(items Array(Dynamic))) AS j
SELECT startsWith(dynamicType(j.items[1]), 'DateTime') AS ok
FROM remote('127.0.0.1', system.one) ORDER BY ok
SETTINGS input_format_try_infer_datetimes = 1;

-- Exercise shared data alongside an exact `Decimal` literal.
SELECT toString(tupleElement(materialize(tuple('{"k.l":6}'::JSON(max_dynamic_paths=0), toDecimal32(1, 2))), 1)) AS s
FROM remote('127.0.0.1', system.one) ORDER BY s;

-- Keep the predicate dependent on the shard column during filter pushdown.
SELECT count()
FROM (SELECT dummy FROM remote('127.0.0.{1,2}', system.one))
WHERE JSONExtractInt(if(dummy = 0, '{"k.l":6}'::JSON, '{}'::JSON), 'k.l') = 6
SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1;

-- Verify that filtering is not limited to the initiator.
SELECT countIf(explain ILIKE '%Filter column: %JSONExtractInt%') > 1
FROM
(
    EXPLAIN actions = 1, distributed = 1
    SELECT count()
    FROM (SELECT dummy FROM remote('127.0.0.{1,2}', system.one))
    WHERE JSONExtractInt(if(dummy = 0, '{"k.l":6}'::JSON, '{}'::JSON), 'k.l') = 6
    SETTINGS allow_push_predicate_ast_for_distributed_subqueries = 1, explain_query_plan_default = 'legacy'
);

SET json_type_escape_dots_in_keys = 0;
SELECT toString(materialize('{"a%2Eb":1,"d%25e":2}'::JSON)) AS s
FROM remote('127.0.0.1', system.one) ORDER BY s;
