-- JSON_EXISTS, JSON_VALUE and JSON_QUERY on the JSON type must return what they return on the same value cast to String.

-- A DateTime without a time zone is written in the server time zone, the cast to String uses the session time zone.
SET session_timezone = '';

SELECT JSON_VALUE('{"a":{"b":"x"}}'::JSON, '$.a.b');

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_memory;
DROP VIEW IF EXISTS oracle;

CREATE TABLE t_src (id UInt32, j JSON(max_dynamic_paths = 2, a.b UInt32, c Nullable(String), t Tuple(x UInt8, y String), SHARED s UInt64))
ENGINE = Memory;
INSERT INTO t_src VALUES
    (1, '{"a":{"b":1,"x":"one"},"c":"c1","arr":[1,2,null,4],"ao":[{"k":1},{"k":2,"m":[1,2]}],"d":{"e":{"f":"deep"}},"n":null}'),
    (2, '{"p":1,"p.q":2,"a-c":"dash","a":{"x":{"y":[1,{"z":2}]}},"f":[1e300,0.5,0.1,-2.5],"str":"a/b\\"q\\u0001"}'),
    (3, '{"t":{"x":7,"y":"ty"},"s":5,"k1":{"k2":[[1,2],[3]]},"dt":"2020-01-01 10:00:00","date":"2020-01-01","b":true}'),
    (4, '{}'),
    (5, '{"ao":[],"arr":"not an array","c":null}');

-- `o` is the text of `j` written with the default settings.
CREATE TABLE t (id UInt32, j JSON(max_dynamic_paths = 2, a.b UInt32, c Nullable(String), t Tuple(x UInt8, y String), SHARED s UInt64), o String)
ENGINE = Memory;
INSERT INTO t SELECT id, j, j::String FROM t_src;
DROP TABLE t_src;

SELECT 'storage';
SELECT id, JSONDynamicPaths(j), JSONSharedDataPaths(j) FROM t ORDER BY id;

SELECT 'values';
SELECT id, JSON_VALUE(j, '$.a.b'), JSON_QUERY(j, '$.a'), JSON_QUERY(j, '$.p'), JSON_VALUE(j, '$.p.q'), JSON_QUERY(j, '$.ao[*].k'),
    JSON_QUERY(j, '$.arr[1 to 3]'), JSON_EXISTS(j, '$.d.e'), JSON_QUERY(j, '$.f')
FROM t ORDER BY id;

-- Per row: the paths where the two inputs differ, then how many paths JSON_QUERY found.
CREATE VIEW oracle AS
WITH ['$', '$.a', '$.a.b', '$.a.x', '$.a.x.y[1].z', '$.c', '$.missing', '$.a.b.c', '$.p', '$.p.q', '$["p.q"]', '$["a-c"]', '$.arr',
    '$.arr[0]', '$.arr[1 to 3]', '$.arr[0, 2]', '$.arr[*]', '$.ao', '$.ao[*].k', '$.ao[1].m[0]', '$.ao[*]', '$.d', '$.d.e', '$.d.e.f',
    '$.d[*]', '$.d[*].e', '$.d[0]', '$[*]', '$[*].a', '$.f[*]', '$.str', '$.t', '$.t.x', '$.s', '$.k1.k2[*][0]', '$.dt', '$.date', '$.b',
    '$.n'] AS P
SELECT id,
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j, P), JSON_EXISTS(j::String, P)) AS exists_differ,
    arrayFilter((p, x, y) -> NOT (x <=> y), P, JSON_VALUE(j, P), JSON_VALUE(j::String, P)) AS value_differ,
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P)) AS query_differ,
    length(arrayFilter(x -> x != '', JSON_QUERY(j, P))) AS found
FROM t;

SELECT 'oracle';
SELECT * FROM oracle ORDER BY id;
SELECT 'allow_complex';
SELECT * FROM oracle ORDER BY id SETTINGS function_json_value_return_type_allow_complex = 1;
SELECT 'allow_nullable';
SELECT * FROM oracle ORDER BY id SETTINGS function_json_value_return_type_allow_nullable = 1;
SELECT 'skip_null_typed_paths';
SELECT * FROM oracle ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;

-- The output format settings change the text of the cast, not the result for the JSON input.
SELECT 'presentation settings';
WITH ['$', '$.a', '$.a.b', '$.a.x', '$.a.x.y[1].z', '$.c', '$.missing', '$.a.b.c', '$.p', '$.p.q', '$["p.q"]', '$["a-c"]', '$.arr',
    '$.arr[0]', '$.arr[1 to 3]', '$.arr[0, 2]', '$.arr[*]', '$.ao', '$.ao[*].k', '$.ao[1].m[0]', '$.ao[*]', '$.d', '$.d.e', '$.d.e.f',
    '$.d[*]', '$.d[*].e', '$.d[0]', '$[*]', '$[*].a', '$.f[*]', '$.str', '$.t', '$.t.x', '$.s', '$.k1.k2[*][0]', '$.dt', '$.date', '$.b',
    '$.n'] AS P
SELECT id,
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j, P), JSON_EXISTS(o, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j, P), JSON_VALUE(o, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(o, P))
FROM t ORDER BY id
SETTINGS output_format_json_quote_64bit_integers = 1, output_format_json_quote_64bit_floats = 1, output_format_json_quote_decimals = 1,
    output_format_json_escape_forward_slashes = 0, output_format_float_precision = 2, date_time_output_format = 'unix_timestamp',
    output_format_json_named_tuples_as_objects = 0, output_format_json_map_as_array_of_tuples = 1;
SELECT countIf(JSON_QUERY(j::String, '$') != JSON_QUERY(o, '$')) > 0 FROM t
SETTINGS output_format_json_quote_64bit_integers = 1, output_format_json_quote_64bit_floats = 1, output_format_json_quote_decimals = 1,
    output_format_json_escape_forward_slashes = 0, output_format_float_precision = 2, date_time_output_format = 'unix_timestamp',
    output_format_json_named_tuples_as_objects = 0, output_format_json_map_as_array_of_tuples = 1;

SELECT 'tuple of paths';
SELECT id, JSON_VALUE(j, ('$.a.b', '$.ao[*].k')) = JSON_VALUE(j::String, ('$.a.b', '$.ao[*].k')),
    JSON_QUERY(j, ('$.a', ('$.p', '$.t'))) = JSON_QUERY(j::String, ('$.a', ('$.p', '$.t')))
FROM t ORDER BY id;

SELECT 'MergeTree';
CREATE TABLE t_merge_tree ENGINE = MergeTree ORDER BY id AS SELECT * FROM t;
RENAME TABLE t TO t_memory;
RENAME TABLE t_merge_tree TO t;
SELECT * FROM oracle ORDER BY id;

-- Floating-point and decimal values: a whole one is an integer, as in the text of the cast, not in the source text `s`.
SELECT 'doubles';
DROP TABLE IF EXISTS t_doubles;
CREATE TABLE t_doubles (id UInt32, s String, j JSON(f64 Float64, f32 Float32, dec Decimal(18, 2), a Array(Float64))) ENGINE = Memory;
INSERT INTO t_doubles SELECT id, s, s FROM VALUES('id UInt32, s String',
    (1, '{"a":[-0.0,1e16],"dec":100000.00,"f32":0.1,"f64":-0.0}'),
    (2, '{"a":[1.8446744073709552e19,1e-7],"dec":1.25,"f32":0.5,"f64":100000.0}'),
    (3, '{"a":[],"dec":0.0,"f32":-2.5,"f64":1e16}'),
    (4, '{"a":[0.1],"dec":-1.25,"f32":0.25,"f64":1.8446744073709552e19}'),
    (5, '{"a":[100000.0],"dec":0.5,"f32":0.0,"f64":1e-7}'),
    (6, '{"a":[],"dec":0.0,"f32":0.0,"f64":"inf"}'));
WITH ['$', '$.a', '$.a[*]', '$.a[0]', '$.dec', '$.f32', '$.f64'] AS P
SELECT id, JSON_QUERY(j, '$'),
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j, P), JSON_EXISTS(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j, P), JSON_VALUE(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P))
FROM t_doubles ORDER BY id;
SELECT JSON_QUERY(j, '$.a'), JSON_QUERY(s, '$.a'), JSON_QUERY(j, '$.f64'), JSON_QUERY(s, '$.f64') FROM t_doubles WHERE id IN (1, 2) ORDER BY id;
-- A stored `inf` is `null`, as in the default text of the cast, also with `output_format_json_quote_denormals = 1`.
SELECT JSON_EXISTS(j, '$.f64'), JSON_VALUE(j, '$.f64'), JSON_QUERY(j, '$.f64'), JSON_QUERY(j, '$') FROM t_doubles WHERE id = 6
SETTINGS output_format_json_quote_denormals = 1;
DROP TABLE t_doubles;

-- Values of the other types, in typed paths, dynamic paths, shared data and the shared variant of Dynamic.
SELECT 'types';
DROP TABLE IF EXISTS t_types;
CREATE TABLE t_types
(
    id UInt32,
    j JSON(u UUID, ip IPv4, ip6 IPv6, e Enum8('x' = 1, 'y' = 2), d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'),
        i128 Int128, u256 UInt256, fs FixedString(3), b Bool, v Variant(Int64, String), dy Dynamic,
        at Array(Tuple(a Int64, b String)), tn Tuple(x Int64, y String), tu Tuple(Int64, String), ma Map(String, Array(Int64)),
        aj Array(JSON(k Int64)), lc LowCardinality(Nullable(String))),
    j_shared JSON(max_dynamic_paths = 0),
    j_variant JSON(max_dynamic_types = 1)
)
ENGINE = Memory;
INSERT INTO t_types SELECT id, s, s, s FROM VALUES('id UInt32, s String',
    (1, '{"u":"61f0c404-5cb3-11e7-907b-a6006ad3dba0","ip":"1.2.3.4","ip6":"::1","e":"x","d32":"2020-01-01","dt":"2020-01-01 10:00:00","dt64":"2020-01-01 10:00:00.123","i128":36893488147419103232,"u256":1180591620717411303424,"fs":"ab","b":true,"v":1,"dy":5,"at":[{"a":1,"b":"x/y"},{"a":2,"b":"q\\"q"}],"tn":{"x":1,"y":"\\u0001"},"tu":[1,"z"],"ma":{"k":[1,2,3]},"aj":[{"k":1,"z":"a"},{"k":2}],"lc":"\\u2028\\u007f"}'),
    (2, '{"u":"00000000-0000-0000-0000-000000000000","ip":"0.0.0.0","e":"y","i128":-9223372036854775809,"u256":5,"b":false,"v":"str","dy":"text","at":[],"tn":{"x":-1,"y":""},"ma":{},"aj":[],"lc":null}'),
    (3, '{"i128":7,"dy":[1,2],"v":null,"aj":[{"z":{"w":[1]}}],"extra":{"n":[{"m":1}]}}'));
WITH ['$', '$.u', '$.ip', '$.ip6', '$.e', '$.d32', '$.dt', '$.dt64', '$.i128', '$.u256', '$.fs', '$.b', '$.v', '$.dy', '$.at', '$.tn', '$.tu',
    '$.ma', '$.aj', '$.lc', '$.extra', '$.at[*].b', '$.at[1].a', '$.aj[*].k', '$.aj[1]', '$.ma.k[0]', '$.ma.k[1 to 2]', '$.tu[1]', '$.tn.y',
    '$.dy[*]', '$.extra.n[0].m'] AS P
SELECT id,
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j, P), JSON_EXISTS(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j, P), JSON_VALUE(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j_shared, P), JSON_EXISTS(j_shared::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j_shared, P), JSON_VALUE(j_shared::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j_shared, P), JSON_QUERY(j_shared::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j_variant, P), JSON_EXISTS(j_variant::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j_variant, P), JSON_VALUE(j_variant::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j_variant, P), JSON_QUERY(j_variant::String, P)),
    length(arrayFilter(x -> x != '', JSON_QUERY(j, P)))
FROM t_types ORDER BY id;
-- U+2028 is shown as <U+2028>, so that the reference has no raw line separator.
SELECT id, replaceAll(JSON_QUERY(j, '$'), '\xE2\x80\xA8', '<U+2028>') FROM t_types ORDER BY id;
SELECT JSON_QUERY(CAST('{"a":[1,{"b":2}]}', 'JSON'), '$.a[1].b') FROM numbers(3);
-- A non-constant extra argument keeps the constant first argument constant in the function.
SELECT JSON_QUERY(CAST('{"a":[1,{"b":2}]}', 'JSON'), '$.a[1].b', number) FROM numbers(3);
DROP TABLE t_types;

-- 512-bit numbers in typed paths, also inside Array, Variant, Map, Tuple and Nullable.
SELECT '512-bit numbers';
DROP TABLE IF EXISTS t_512;
CREATE TABLE t_512
(
    id UInt32,
    j JSON(i Int512, u UInt512, d Decimal(153, 1), dh Decimal(153, 150), a Array(Int512), v Variant(Int512, String),
        m Map(String, UInt512), t Tuple(x Decimal(153, 2), y Int512), n Nullable(Int512))
)
ENGINE = Memory;
INSERT INTO t_512 SELECT id, s FROM VALUES('id UInt32, s String',
    (1, '{"i":-18446744073709551616,"u":115792089237316195423570985008687907853269984665640564039457584007913129639936,"d":-1.5,"dh":0.125,"a":[1,-57896044618658097711785492504343953926634992332820282019728792003956564819969],"v":-18446744073709551617,"m":{"k":18446744073709551616},"t":{"x":2.25,"y":-1},"n":5}'),
    (2, '{"i":-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048,"u":13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095,"d":"12345678901234567890123456789012345678901234567890123456789012345678901234567890.5","dh":-1.333,"a":[],"v":"text","m":{},"t":{"x":-0.01,"y":0},"n":null}'),
    (3, '{}'));
WITH ['$', '$.i', '$.u', '$.d', '$.dh', '$.a', '$.a[0]', '$.a[1]', '$.a[*]', '$.v', '$.m', '$.m.k', '$.t', '$.t.x', '$.t.y', '$.n', '$.z'] AS P
SELECT id,
    arrayFilter((p, x, y) -> x != y, P, JSON_EXISTS(j, P), JSON_EXISTS(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_VALUE(j, P), JSON_VALUE(j::String, P)),
    arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P)),
    length(arrayFilter(x -> x != '', JSON_QUERY(j, P)))
FROM t_512 ORDER BY id;
SELECT id, JSON_QUERY(j, '$') FROM t_512 ORDER BY id;
DROP TABLE t_512;

SELECT 'escaped dots';
DROP TABLE t;
CREATE TABLE t (id UInt32, j JSON) ENGINE = Memory;
INSERT INTO t SETTINGS json_type_escape_dots_in_keys = 1 VALUES (1, '{"a.b":1,"a":{"c":2}}'), (2, '{"a%2Eb":3}');
WITH ['$["a.b"]', '$."a%2Eb"', '$.a', '$.a.c', '$'] AS P
SELECT id, JSON_QUERY(j, P), arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P))
FROM t ORDER BY id SETTINGS json_type_escape_dots_in_keys = 1;
WITH ['$["a.b"]', '$."a%2Eb"', '$.a', '$.a.c', '$'] AS P
SELECT id, JSON_QUERY(j, P), arrayFilter((p, x, y) -> x != y, P, JSON_QUERY(j, P), JSON_QUERY(j::String, P))
FROM t ORDER BY id SETTINGS json_type_escape_dots_in_keys = 0;

SELECT 'Nullable, Dynamic';
SELECT JSON_VALUE(x, '$.a') <=> JSON_VALUE(x::Nullable(String), '$.a'), JSON_QUERY(x, '$') <=> JSON_QUERY(x::Nullable(String), '$')
FROM (SELECT arrayJoin([NULL, '{"a":1}'])::Nullable(JSON) AS x);
SELECT JSON_VALUE(d, '$.a.b'), JSON_QUERY(d, '$.a'), JSON_QUERY(d, '$') = JSON_QUERY(d::String, '$')
FROM (SELECT '{"a":{"b":1}}'::JSON::Dynamic AS d);

SELECT 'allow_simdjson';
SELECT id, JSON_QUERY(j, '$'), JSON_VALUE(j, '$.a.c'), JSON_EXISTS(j, '$.a') FROM t ORDER BY id SETTINGS allow_simdjson = 0;
SELECT id, JSON_QUERY(j, '$'), JSON_VALUE(j, '$.a.c'), JSON_EXISTS(j, '$.a') FROM t ORDER BY id SETTINGS allow_simdjson = 1;
SELECT JSON_VALUE(j::String, '$.a') FROM t SETTINGS allow_simdjson = 0; -- { serverError NOT_IMPLEMENTED }

SELECT 'many rows';
WITH ['$.id', '$.k3', '$.o', '$.o.v1', '$.o.v1[1].w', '$.o.v2[*]'] AS P
SELECT count(), countIf(JSON_QUERY(j, P) = JSON_QUERY(j::String, P) AND JSON_VALUE(j, P) = JSON_VALUE(j::String, P)),
    countIf(JSON_QUERY(j, '$.o.v1[1].w') != '')
FROM
(
    SELECT ('{"id":' || toString(number) || ',"k' || toString(number % 7) || '":' || toString(number) || ',"o":{"v' || toString(number % 3)
        || '":[' || toString(number) || ',{"w":' || toString(number % 5) || '}]}}')::JSON(max_dynamic_paths = 4) AS j
    FROM numbers(1000)
);

SELECT 'session_timezone';
CREATE TABLE t_tz (id UInt32, j JSON(max_dynamic_paths = 1, ts DateTime), INDEX idx JSON_VALUE(j, '$.ts') TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
-- A typed path, a dynamic path and shared data with the same DateTime. The index is built in one session time zone and read in another.
INSERT INTO t_tz SELECT number, CAST(map('ts', toDateTime(1577836800 + number), 'd', toDateTime(1577836800 + number), 's', toDateTime(1577836800 + number)),
    'JSON(max_dynamic_paths = 1, ts DateTime)')
FROM numbers(10) SETTINGS session_timezone = 'America/New_York';
-- In the same query the cast to String still writes the session time zone.
WITH toString(toDateTime(1577836805, 'UTC'), serverTimezone()) AS v, toString(toDateTime(1577836805, 'UTC'), 'Asia/Kathmandu') AS k
SELECT JSONDynamicPaths(j), JSONSharedDataPaths(j), [JSON_VALUE(j, '$.ts'), JSON_VALUE(j, '$.d'), JSON_VALUE(j, '$.s')] = [v, v, v],
    JSON_QUERY(j, '$.s') = '["' || v || '"]', JSON_QUERY(j, '$') = '[{"d":"' || v || '","s":"' || v || '","ts":"' || v || '"}]',
    j::String = '{"d":"' || k || '","s":"' || k || '","ts":"' || k || '"}'
FROM t_tz WHERE id = 5 SETTINGS session_timezone = 'Asia/Kathmandu', max_threads = 1;
SELECT count() FROM t_tz WHERE JSON_VALUE(j, '$.ts') = toString(toDateTime(1577836805, 'UTC'), serverTimezone())
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 1, force_data_skipping_indices = 'idx', use_query_condition_cache = 0;
SELECT count() FROM t_tz WHERE JSON_VALUE(j, '$.ts') = toString(toDateTime(1577836805, 'UTC'), serverTimezone())
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 0, use_query_condition_cache = 0;
-- The text in the session time zone is found only if it is the same as in the server time zone.
WITH toString(toDateTime(1577836805, 'UTC'), 'Asia/Kathmandu') AS k
SELECT count() = (k = toString(toDateTime(1577836805, 'UTC'), serverTimezone())) FROM t_tz WHERE JSON_VALUE(j, '$.ts') = k
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 1, force_data_skipping_indices = 'idx', use_query_condition_cache = 0;
WITH toString(toDateTime(1577836805, 'UTC'), 'Asia/Kathmandu') AS k
SELECT count() = (k = toString(toDateTime(1577836805, 'UTC'), serverTimezone())) FROM t_tz WHERE JSON_VALUE(j, '$.ts') = k
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 0, use_query_condition_cache = 0;
DROP TABLE t_tz;

-- A key with N dotted components is an object N levels deep, deeper than the String input can parse.
SELECT 'deep key';
CREATE TABLE t_deep (j JSON) ENGINE = Memory;
INSERT INTO t_deep SELECT ('{"' || arrayStringConcat(arrayMap(x -> 'k', range(1100)), '.') || '":1,"o":2}')::JSON;
SELECT JSON_VALUE(j, '$.o'), JSON_VALUE(j::String, '$.o'), JSON_EXISTS(j, '$.o'), JSON_EXISTS(j::String, '$.o') FROM t_deep;
DROP TABLE t_deep;
CREATE TABLE t_deeper (j JSON) ENGINE = Memory;
INSERT INTO t_deeper SELECT ('{"' || arrayStringConcat(arrayMap(x -> 'k', range(100000)), '.') || '":1}')::JSON;
SELECT JSON_EXISTS(j, '$.k.k.k') FROM t_deeper;
SELECT JSON_QUERY(j, '$') FROM t_deeper; -- { serverError TOO_DEEP_RECURSION }
DROP TABLE t_deeper;

DROP VIEW oracle;
DROP TABLE t;
DROP TABLE t_memory;
