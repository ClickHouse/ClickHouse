-- The JSONExtract functions on the JSON type read the stored values, never their text, and only the subcolumn of the
-- constant path of the keys.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_json_native;
DROP TABLE IF EXISTS t_json_native_memory;
DROP TABLE IF EXISTS t_json_native_shared_data;
DROP TABLE IF EXISTS t_json_native_shared_variant;
DROP TABLE IF EXISTS t_json_native_nullable;
DROP TABLE IF EXISTS t_json_native_escaped;
DROP TABLE IF EXISTS t_json_native_skip_null;
DROP TABLE IF EXISTS t_json_native_skip_null_shared;
DROP TABLE IF EXISTS t_json_native_float;
DROP TABLE IF EXISTS t_json_native_conv;

CREATE TABLE t_json_native
(
    id UInt64,
    j JSON(t1 Int64, ts String, tn Nullable(Int64), ta Array(Int64), tj JSON(x Int64), td Date, tdec Decimal(10, 2),
        tm Map(String, Int64), tt Tuple(a Int64, b String), tbig Int128, tuuid UUID, tlc LowCardinality(String), tdyn Dynamic)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_json_native VALUES
(1, '{"tdyn":{"x":1},"t1":5,"ts":"123","tn":null,"ta":[1,2,3],"tj":{"x":3},"td":"2020-01-01","tdec":1.23,"tm":{"k":1,"x.y":2},"tt":{"a":7,"b":"q"},"tbig":"170141183460469231731687303715884105727","tuuid":"61f0c404-5cb3-11e7-907b-a6006ad3dba0","tlc":"lc","a":{"b":1,"c":"x"},"arr":[1,2,3],"objs":[{"x":1},{"x":2}],"s":"str","f":1.5,"bo":true,"n":null,"k.d":10,"Kc":1,"kc":2,"big":18446744073709551615,"neg":-5,"dup":1,"dup.q":2,"":"empty","e":{"":3}}'),
(2, '{"tdyn":5,"t1":7,"tn":4,"tj":{"x":4},"a":{"b":2},"s":"y","arr":["a",1]}'),
(3, '{}');

CREATE TABLE t_json_native_memory AS t_json_native ENGINE = Memory;
INSERT INTO t_json_native_memory SELECT * FROM t_json_native;

SELECT '-- (a) the value model';
SELECT 'has', id, JSONHas(j), JSONHas(j, 'a'), JSONHas(j, 'a', 'b'), JSONHas(j, 'zz'), JSONHas(j, 't1'), JSONHas(j, 'tn'), JSONHas(j, 'n'), JSONHas(j, 'arr', 2) FROM t_json_native ORDER BY id;
SELECT 'valid', id, isValidJSON(j) FROM t_json_native ORDER BY id;
SELECT 'length', id, JSONLength(j), JSONLength(j, 'a'), JSONLength(j, 'arr'), JSONLength(j, 'tm'), JSONLength(j, 'tt'), JSONLength(j, 'ta'), JSONLength(j, 's') FROM t_json_native ORDER BY id;
SELECT 'key', id, JSONKey(j), JSONKey(j, 'a'), JSONKey(j, 'a', 'b'), JSONKey(j, 'zz'), JSONKey(j, 1), JSONKey(j, 'a', 2), JSONKey(j, 'tt', 2), JSONKey(j, 'tj', 'x') FROM t_json_native ORDER BY id;
SELECT 'type', id, JSONType(j), JSONType(j, 'a'), JSONType(j, 'arr'), JSONType(j, 's'), JSONType(j, 'f'), JSONType(j, 'bo'), JSONType(j, 'n'), JSONType(j, 'big'), JSONType(j, 'neg') FROM t_json_native ORDER BY id;
SELECT 'type typed', id, JSONType(j, 't1'), JSONType(j, 'ts'), JSONType(j, 'tn'), JSONType(j, 'ta'), JSONType(j, 'tj'), JSONType(j, 'td'), JSONType(j, 'tdec'), JSONType(j, 'tm'), JSONType(j, 'tt'), JSONType(j, 'tbig'), JSONType(j, 'tuuid'), JSONType(j, 'tlc') FROM t_json_native ORDER BY id;
SELECT 'int', id, JSONExtractInt(j, 't1'), JSONExtractInt(j, 'a', 'b'), JSONExtractInt(j, 'a.b'), JSONExtractInt(j, 's'), JSONExtractInt(j, 'ts'), JSONExtractInt(j, 'f'), JSONExtractInt(j, 'neg'), JSONExtractInt(j, 'arr', 1), JSONExtractInt(j, 'arr', -1), JSONExtractInt(j, 'arr', 5) FROM t_json_native ORDER BY id;
SELECT 'uint float bool', id, JSONExtractUInt(j, 'big'), JSONExtractUInt(j, 'neg'), JSONExtractFloat(j, 'f'), JSONExtractFloat(j, 't1'), JSONExtractBool(j, 'bo'), JSONExtractBool(j, 't1'), JSONExtractBool(j, 'f') FROM t_json_native ORDER BY id;
SELECT 'string', id, JSONExtractString(j, 's'), JSONExtractString(j, 'ts'), JSONExtractString(j, 't1'), JSONExtractString(j, 'a'), JSONExtractString(j, 'arr'), JSONExtractString(j, 'n'), JSONExtractString(j, 'tlc') FROM t_json_native ORDER BY id;
SELECT 'keys', id, JSONExtractKeys(j), JSONExtractKeys(j, 'a'), JSONExtractKeys(j, 'tm'), JSONExtractKeys(j, 'tt'), JSONExtractKeys(j, 'arr') FROM t_json_native ORDER BY id;
SELECT 'kv', id, JSONExtractKeysAndValues(j, 'a', 'String'), JSONExtractKeysAndValues(j, 'tm', 'Int64') FROM t_json_native ORDER BY id;
SELECT 'raw', id, JSONExtractRaw(j, 'a'), JSONExtractRaw(j, 'arr'), JSONExtractRaw(j, 's'), JSONExtractRaw(j, 'zz'), JSONExtractRaw(j, 'tn'), JSONExtractRaw(j, 'ta'), JSONExtractRaw(j, 'tj'), JSONExtractRaw(j, 'objs', 2) FROM t_json_native ORDER BY id;
SELECT 'raw root', id, JSONExtractRaw(j) FROM t_json_native ORDER BY id;
SELECT 'array raw', id, JSONExtractArrayRaw(j, 'arr'), JSONExtractArrayRaw(j, 'objs'), JSONExtractArrayRaw(j, 'ta'), JSONExtractArrayRaw(j, 'a') FROM t_json_native ORDER BY id;
SELECT 'kv raw', id, JSONExtractKeysAndValuesRaw(j, 'a'), JSONExtractKeysAndValuesRaw(j, 'tt') FROM t_json_native ORDER BY id;
SELECT 'extract', id, JSONExtract(j, 'arr', 'Array(Int64)'), JSONExtract(j, 'a', 'Tuple(b Int64, c String)'), JSONExtract(j, 'a', 'Map(String, String)'), JSONExtract(j, 's', 'LowCardinality(String)'), JSONExtract(j, 'zz', 'Nullable(Int64)'), JSONExtract(j, 'n', 'Nullable(Int64)') FROM t_json_native ORDER BY id;
SELECT 'extract tuple', id, JSONExtract(j, 'Tuple(t1 Int64, s String)'), JSONExtract(j, 'tt', 'Tuple(a Int64, b String)'), JSONExtract(j, 'tt', 'Tuple(Int64, String)') FROM t_json_native ORDER BY id;
SELECT 'extract json', id, JSONExtract(j, 'a', 'JSON'), JSONExtract(j, 'tj', 'JSON(x Int64)') FROM t_json_native ORDER BY id;
SELECT 'extract json paths', id, dynamicType(x.td), x.td, dynamicType(x.tdec), x.tdec, dynamicType(x.tbig), x.tbig, dynamicType(x.tuuid), dynamicType(x.ta), x.ta, dynamicType(x.s), x.s FROM (SELECT id, JSONExtract(j, 'JSON') AS x FROM t_json_native) ORDER BY id;
SELECT 'extract json shared', id, dynamicType(x.td), x.td, dynamicType(x.tdec), x.tdec, dynamicType(x.tbig), x.tbig, dynamicType(x.tuuid), dynamicType(x.ta), x.ta, dynamicType(x.s), x.s FROM (SELECT id, JSONExtract(j, 'JSON(max_dynamic_paths = 0)') AS x FROM t_json_native) ORDER BY id;
SELECT 'extract dynamic', id, JSONExtract(j, 'a', 'Dynamic') AS d, dynamicType(d), JSONExtract(j, 'td', 'Dynamic') AS dd, dynamicType(dd) FROM t_json_native ORDER BY id;
SELECT 'case insensitive', id, JSONExtractIntCaseInsensitive(j, 'T1'), JSONExtractIntCaseInsensitive(j, 'KC'), JSONExtractStringCaseInsensitive(j, 'S'), JSONExtractRawCaseInsensitive(j, 'A'), JSONExtractKeysCaseInsensitive(j, 'A') FROM t_json_native ORDER BY id;
SELECT 'case insensitive dotted', id, JSONExtractIntCaseInsensitive(j, 'A.B'), JSONExtractIntCaseInsensitive(j, 'TJ.X'), JSONExtractIntCaseInsensitive(j, 'TM.X.Y'), JSONExtractIntCaseInsensitive(j, 'K.D'), JSONExtractStringCaseInsensitive(j, 'A.C') FROM t_json_native ORDER BY id;
SELECT 'case insensitive overlap', id, JSONExtractIntCaseInsensitive(j, 'DUP.Q'), JSONExtractIntCaseInsensitive(j, 'dup.q'), JSONExtractInt(j, 'dup.q') FROM t_json_native ORDER BY id;
SELECT 'case insensitive split', id, JSONExtractIntCaseInsensitive(j, 'dup', 'q'), JSONExtractIntCaseInsensitive(j, 'DUP', 'Q'), JSONExtractInt(j, 'dup', 'q'), JSONExtractIntCaseInsensitive(j, 'TM', 'X.Y'), JSONExtractInt(j, 'tm', 'x.y'), JSONExtractIntCaseInsensitive(j, 'TM', 'X', 'Y'), JSONExtractInt(j, 'tm', 'x', 'y'), JSONExtractIntCaseInsensitive(j, 'TJ', 'X'), JSONExtractInt(j, 'tj', 'x') FROM t_json_native ORDER BY id;

SELECT '-- (b) return types';
SELECT toTypeName(JSONExtractRaw(j, 'a')), toTypeName(JSONExtractArrayRaw(j, 'arr')), toTypeName(JSONExtractKeysAndValuesRaw(j, 'a')), toTypeName(JSONExtractRawCaseInsensitive(j, 'a')) FROM t_json_native LIMIT 1;
SELECT toTypeName(JSONExtractRaw(j.a, 'b')), toTypeName(JSONExtractArrayRaw(j.arr)) FROM t_json_native LIMIT 1;
SELECT 'stored types', id, dynamicType(JSONExtractRaw(j, 's')), dynamicType(JSONExtractRaw(j, 'big')), dynamicType(JSONExtractRaw(j, 'a')), dynamicType(JSONExtractRaw(j, 't1')), dynamicType(JSONExtractRaw(j, 'tn')), dynamicType(JSONExtractRaw(j, 'td')), dynamicType(JSONExtractRaw(j, 'tlc')), dynamicType(JSONExtractRaw(j, 'tj')), dynamicType(JSONExtractRaw(j, 'tt')) FROM t_json_native ORDER BY id;

SELECT '-- (c) a Dynamic argument is a value';
SELECT 'dynamic', id, JSONExtractInt(j['a'], 'b'), JSONExtractInt(JSONExtractRaw(j, 'a'), 'b'), JSONExtractInt(j.^a, 'b'), JSONLength(j.arr), JSONType(j['a']), JSONType(j.s), JSONExtractString(j.s), isValidJSON(j['a']), isValidJSON(j.zz), JSONHas(j.zz) FROM t_json_native ORDER BY id;

SELECT '-- (d00) the text of stored values';
SELECT 'text', id, JSONExtractString(j, 'tdec'), JSONExtract(j, 'tbig', 'String'), JSONExtractString(j, 'td'), JSONExtractString(j, 'tuuid'), JSONExtractRaw(j, 'ts') AS r, dynamicType(r) FROM t_json_native ORDER BY id;
SELECT 'text inference', id, JSONExtractRaw(j, 'ts') AS r, dynamicType(r) FROM t_json_native ORDER BY id SETTINGS cast_string_to_dynamic_use_inference = 1, optimize_functions_to_subcolumns = 1;
SELECT 'text inference', id, JSONExtractRaw(j, 'ts') AS r, dynamicType(r) FROM t_json_native ORDER BY id SETTINGS cast_string_to_dynamic_use_inference = 1, optimize_functions_to_subcolumns = 0;

SELECT '-- (d0) stored values';
SELECT 'stored', id, JSONExtract(j, 'tdec', 'Decimal(20, 4)'), JSONExtract(j, 'tbig', 'Int128'), JSONExtract(j, 'td', 'Date'), JSONExtract(j, 'td', 'DateTime(\'UTC\')'), JSONExtractInt(j, 'td'), JSONExtract(j, 'tuuid', 'UUID'), JSONExtract(j, 'tuuid', 'Int64'), JSONExtractFloat(j, 'tdec'), JSONExtractInt(j, 'tbig') FROM t_json_native ORDER BY id;
SELECT 'stored wrapped', id, JSONExtract(j, 'td', 'Nullable(Date)'), JSONExtract(j, 'td', 'LowCardinality(Date)'), JSONExtract(j, 'ta', 'Array(Decimal(10, 1))'), JSONExtract(j, 'tdec', 'Variant(Decimal(10, 2), String)'), JSONExtract(j, 'tuuid', 'Nullable(Int64)') FROM t_json_native ORDER BY id;
SELECT 'variant strict', id, JSONExtract(j, 'tdec', 'Variant(Int64, Float64)') AS v, variantType(v), JSONExtract(j, 'tdec', 'Variant(Bool, Float64)') AS w, variantType(w) FROM t_json_native ORDER BY id;
SELECT 'variant strict text', x, JSONExtract(x, 'v', 'Variant(Int64, Float64)') AS v, variantType(v), JSONExtract(x, 'v', 'Variant(Bool, Float64)') AS w, variantType(w) FROM (SELECT arrayJoin(['{"v":1.23}', '{"v":0.0}']) AS x);
CREATE TABLE t_json_native_float (id UInt64, j JSON(f32 Float32, f64 Float64, d Decimal(10, 2), af Array(Float32), tf Tuple(x Float32), mf Map(String, Float32))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_float VALUES (1, '{"f32":1.5,"f64":1.5,"d":1.5,"af":[1.5,2],"tf":{"x":1.5},"mf":{"k":1.5}}'), (2, '{"f32":-2.75,"f64":-2.75,"d":-2.75,"af":[],"tf":{"x":0},"mf":{}}'), (3, '{"f32":3,"f64":3,"d":3,"af":[3],"tf":{"x":3},"mf":{"k":3}}');
SELECT 'stored float', id, JSONExtractInt(j, 'f32'), JSONExtractInt(j, 'f64'), JSONExtractInt(j, 'd'), JSONExtract(j, 'f32', 'Int64'), JSONExtractUInt(j, 'f32'), JSONExtract(j, 'af', 'Array(Int64)'), JSONExtract(j, 'tf', 'Tuple(x Int64)'), JSONExtract(j, 'mf', 'Map(String, Int64)'), JSONExtract(j, 'f32', 'Variant(Int64, Float64)') AS v, variantType(v) FROM t_json_native_float ORDER BY id;
SELECT 'stored float text', x, JSONExtractInt(x, 'f'), JSONExtract(x, 'af', 'Array(Int64)'), JSONExtract(x, 'f', 'Variant(Int64, Float64)') AS v, variantType(v) FROM (SELECT arrayJoin(['{"f":1.5,"af":[1.5,2]}', '{"f":-2.75,"af":[]}', '{"f":3.0,"af":[3]}']) AS x);
CREATE TABLE t_json_native_conv (id UInt64, j JSON(f32 Float32, f64 Float64, i128 Int128, d Decimal(10, 2), ip IPv4, af Array(Float32))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_conv VALUES (1, '{"f32":1.5,"f64":1.5,"i128":1,"d":1.5,"ip":"1.2.3.4","af":[1.5,2]}'), (2, '{"f32":-2.75,"f64":-2.75,"i128":-2,"d":-2.75,"ip":"10.0.0.1","af":[]}'), (3, '{"f32":3,"f64":3,"i128":3,"d":3,"ip":"255.255.255.255","af":[3]}');
SELECT 'stored bool', id, JSONExtract(j, 'f32', 'Bool') AS b, toUInt8(b), b = true, JSONExtract(j, 'i128', 'Bool') AS c, toUInt8(c), JSONExtract(j, 'f64', 'Bool') AS e, toUInt8(e), arrayMap(x -> toUInt8(x), JSONExtract(j, 'af', 'Array(Bool)')) FROM t_json_native_conv ORDER BY id;
SELECT 'stored ip', id, JSONExtract(j, 'ip', 'IPv6') AS a, a = j.ip::IPv6, JSONExtract(j, 'ip', 'Nullable(IPv6)'), JSONExtract(j, 'ip', 'IPv4') FROM t_json_native_conv ORDER BY id;
SELECT 'stored date', id, JSONExtract(j, 'f32', 'Date'), JSONExtract(j, 'f32', 'Date32'), JSONExtract(j, 'f32', 'DateTime(\'UTC\')'), JSONExtract(j, 'f32', 'Time'), JSONExtract(j, 'i128', 'Date'), JSONExtract(j, 'd', 'DateTime(\'UTC\')'), JSONExtract(j, 'f32', 'Nullable(Date)'), JSONExtract(j, 'f32', 'Variant(Date, Int64)') AS v, variantType(v) FROM t_json_native_conv ORDER BY id;

SELECT '-- (d) principle 1: only the subcolumn of the path is read';
SET optimize_functions_to_subcolumns = 1;
SELECT 'subcolumn', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractInt(j, 'a', 'b') FROM t_json_native) WHERE explain ILIKE '%j.@`a`.b%';
SELECT 'subcolumn', count() FROM (EXPLAIN QUERY TREE SELECT JSONHas(j, 'a') FROM t_json_native) WHERE explain ILIKE '%j.@`a`%';
SELECT 'subcolumn', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractString(j, 's') FROM t_json_native) WHERE explain ILIKE '%j.@`s`%';
SELECT 'subcolumn', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractRaw(j, 'a') FROM t_json_native) WHERE explain ILIKE '%COLUMN%j.@`a`%';
SELECT 'subcolumn', count() FROM (EXPLAIN QUERY TREE SELECT JSONKey(j, 'a', 'b') FROM t_json_native) WHERE explain ILIKE '%j.@`a`.b%';
SELECT 'typed', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractInt(j, 'tj', 'x') FROM t_json_native) WHERE explain ILIKE '%_CAST%' OR explain ILIKE '%j.@`tj`%';
SELECT 'typed has', count() FROM (EXPLAIN QUERY TREE SELECT JSONHas(j, 'tn') FROM t_json_native) WHERE explain ILIKE '%COLUMN id%';
SELECT 'root constants', count() FROM (EXPLAIN QUERY TREE SELECT isValidJSON(j), JSONHas(j), JSONType(j), JSONKey(j), JSONKey(j, 't1') FROM t_json_native) WHERE explain ILIKE '%COLUMN id%';
SELECT 'whole column', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractIntCaseInsensitive(j, 't1') FROM t_json_native) WHERE explain ILIKE '%j.@%';
SELECT 'whole column', count() FROM (EXPLAIN QUERY TREE SELECT JSONLength(j) FROM t_json_native) WHERE explain ILIKE '%j.@%';
SELECT 'whole column', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractInt(j, materialize('t1')) FROM t_json_native) WHERE explain ILIKE '%j.@%';

SELECT '-- (e) the subcolumn and the whole column give the same results';
SELECT 'equal', sum(cityHash64(id, toString(tuple(JSONHas(j, 'a', 'b'), JSONHas(j, 'tn'), JSONLength(j, 'a'), JSONKey(j, 'a'), JSONKey(j, 'a', 'b'), JSONType(j, 'tn'), JSONExtractInt(j, 'a', 'b'), JSONExtractString(j, 'a'), JSONExtractRaw(j, 'a'), JSONExtractRaw(j, 'tn'), JSONExtractRaw(j, 'tlc'), dynamicType(JSONExtractRaw(j, 'tlc')), JSONExtractArrayRaw(j, 'ta'), JSONExtractKeys(j, 'tm'), JSONExtract(j, 'tn', 'Nullable(Int64)'), JSONExtractInt(j, 'tj', 'x'))))) FROM t_json_native SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'equal', sum(cityHash64(id, toString(tuple(JSONHas(j, 'a', 'b'), JSONHas(j, 'tn'), JSONLength(j, 'a'), JSONKey(j, 'a'), JSONKey(j, 'a', 'b'), JSONType(j, 'tn'), JSONExtractInt(j, 'a', 'b'), JSONExtractString(j, 'a'), JSONExtractRaw(j, 'a'), JSONExtractRaw(j, 'tn'), JSONExtractRaw(j, 'tlc'), dynamicType(JSONExtractRaw(j, 'tlc')), JSONExtractArrayRaw(j, 'ta'), JSONExtractKeys(j, 'tm'), JSONExtract(j, 'tn', 'Nullable(Int64)'), JSONExtractInt(j, 'tj', 'x'))))) FROM t_json_native SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'equal', sum(cityHash64(id, toString(tuple(JSONHas(j, 'a', 'b'), JSONHas(j, 'tn'), JSONLength(j, 'a'), JSONKey(j, 'a'), JSONKey(j, 'a', 'b'), JSONType(j, 'tn'), JSONExtractInt(j, 'a', 'b'), JSONExtractString(j, 'a'), JSONExtractRaw(j, 'a'), JSONExtractRaw(j, 'tn'), JSONExtractRaw(j, 'tlc'), dynamicType(JSONExtractRaw(j, 'tlc')), JSONExtractArrayRaw(j, 'ta'), JSONExtractKeys(j, 'tm'), JSONExtract(j, 'tn', 'Nullable(Int64)'), JSONExtractInt(j, 'tj', 'x'))))) FROM t_json_native_memory;

SELECT '-- (f) constant and non-constant keys';
SELECT 'keys', id, JSONExtractInt(j, 'a', 'b') = JSONExtractInt(j, materialize('a'), materialize('b')), JSONExtractString(j, 'tt', 'b') = JSONExtractString(j, materialize('tt'), materialize('b')), JSONHas(j, 'tj', 'x') = JSONHas(j, materialize('tj'), materialize('x')) FROM t_json_native ORDER BY id;
SELECT 'value and sub-paths', id, JSONExtractInt(j, 'dup'), JSONExtractInt(j, 'dup', 'q'), JSONExtractInt(j, materialize('dup'), materialize('q')) FROM t_json_native ORDER BY id;

SELECT 'empty keys', id, JSONExtractString(j, ''), JSONHas(j, ''), JSONExtractInt(j, 'e', ''), JSONExtractInt(j, 'e.'), JSONExtractInt(j, materialize('e'), materialize('')) FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'empty keys', id, JSONExtractString(j, ''), JSONHas(j, ''), JSONExtractInt(j, 'e', ''), JSONExtractInt(j, 'e.'), JSONExtractInt(j, materialize('e'), materialize('')) FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT '-- (g) json_type_escape_dots_in_keys';
SET json_type_escape_dots_in_keys = 1;
CREATE TABLE t_json_native_escaped (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_escaped VALUES (1, '{"a.b":1,"a":{"b":2}}');
SELECT 'escaped', JSONExtractInt(j, 'a.b'), JSONExtractInt(j, 'a', 'b'), JSONExtractInt(j, materialize('a.b')), JSONExtractKeys(j) FROM t_json_native_escaped SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'escaped', JSONExtractInt(j, 'a.b'), JSONExtractInt(j, 'a', 'b'), JSONExtractInt(j, materialize('a.b')), JSONExtractKeys(j) FROM t_json_native_escaped SETTINGS optimize_functions_to_subcolumns = 1;
SET json_type_escape_dots_in_keys = 0;
SELECT 'not escaped', id, JSONExtractInt(j, 'k.d'), JSONExtractInt(j, 'k', 'd'), JSONExtractInt(j, materialize('k.d')) FROM t_json_native ORDER BY id;

SELECT '-- (h) paths through typed values';
SELECT 'typed carriers', id, JSONExtractInt(j, 'tj', 'x'), JSONExtractInt(j, 'tj.x'), JSONExtractInt(j, 'tt', 'a'), JSONExtractInt(j, 'tm', 'k'), JSONExtractInt(j, 'ta', 1), JSONHas(j, 'tj', 'x'), JSONKey(j, 'tj', 'x'), JSONExtractInt(j, 'tm', 'x.y'), JSONExtractInt(j, 'tm.x.y') FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'typed carriers', id, JSONExtractInt(j, 'tj', 'x'), JSONExtractInt(j, 'tj.x'), JSONExtractInt(j, 'tt', 'a'), JSONExtractInt(j, 'tm', 'k'), JSONExtractInt(j, 'ta', 1), JSONHas(j, 'tj', 'x'), JSONKey(j, 'tj', 'x'), JSONExtractInt(j, 'tm', 'x.y'), JSONExtractInt(j, 'tm.x.y') FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'typed dynamic', id, JSONHas(j, 'tdyn'), JSONHas(j, 'tdyn', 'x'), JSONExtractInt(j, 'tdyn', 'x'), JSONType(j, 'tdyn'), JSONKey(j, 'tdyn'), JSONExtractRaw(j, 'tdyn') FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'typed dynamic', id, JSONHas(j, 'tdyn'), JSONHas(j, 'tdyn', 'x'), JSONExtractInt(j, 'tdyn', 'x'), JSONType(j, 'tdyn'), JSONKey(j, 'tdyn'), JSONExtractRaw(j, 'tdyn') FROM t_json_native ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT '-- (i) type_json_skip_null_typed_paths';
SELECT 'skip null', id, JSONHas(j, 'tn'), JSONHas(j, 't1'), JSONExtractRaw(j, 'tn'), has(JSONExtractKeys(j), 'tn'), JSONType(j, 'tn') FROM t_json_native ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1, optimize_functions_to_subcolumns = 0;
SELECT 'skip null', id, JSONHas(j, 'tn'), JSONHas(j, 't1'), JSONExtractRaw(j, 'tn'), has(JSONExtractKeys(j), 'tn'), JSONType(j, 'tn') FROM t_json_native ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1, optimize_functions_to_subcolumns = 1;
SET type_json_skip_null_typed_paths = 1;
SELECT 'skip null', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractInt(j, 'a', 'b') FROM t_json_native) WHERE explain ILIKE '%j.@%';
SET type_json_skip_null_typed_paths = 0;
CREATE TABLE t_json_native_skip_null (id UInt64, j JSON(a Dynamic, tn Nullable(Int64), p.q Nullable(Int64))) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_json_native_skip_null_shared (id UInt64, j JSON(a Dynamic, tn Nullable(Int64), p.q Nullable(Int64), max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_skip_null VALUES (1, '{"a.b":1,"p":{"r":7}}'), (2, '{"a":{"b":2},"tn":3,"p":{"q":5}}'), (3, '{}');
INSERT INTO t_json_native_skip_null_shared SELECT * FROM t_json_native_skip_null;
SELECT 'skip null keys', id, JSONExtractInt(j, 'a.b'), JSONExtractInt(j, materialize('a.b')), JSONExtractInt(j, materialize('a'), materialize('b')), JSONHas(j, 'a', 'b'), JSONHas(j, materialize('a.b')), JSONHas(j, 'tn'), JSONHas(j, materialize('tn')), JSONExtractRaw(j, materialize('tn')), JSONHas(j, 'p'), JSONHas(j, materialize('p')), JSONExtractRaw(j, materialize('p')) FROM t_json_native_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
SELECT 'skip null keys shared', id, JSONExtractInt(j, 'a.b'), JSONExtractInt(j, materialize('a.b')), JSONExtractInt(j, materialize('a'), materialize('b')), JSONHas(j, 'a', 'b'), JSONHas(j, materialize('a.b')), JSONHas(j, 'tn'), JSONHas(j, materialize('tn')), JSONExtractRaw(j, materialize('tn')), JSONHas(j, 'p'), JSONHas(j, materialize('p')), JSONExtractRaw(j, materialize('p')) FROM t_json_native_skip_null_shared ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
SELECT 'skip null keys case insensitive', id, JSONExtractIntCaseInsensitive(j, 'A.B'), JSONExtractInt(j, 'a.b'), JSONExtractIntCaseInsensitive(j, 'P.R'), JSONExtractInt(j, 'p.r') FROM t_json_native_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;
SELECT 'skip null keys case insensitive split', id, JSONExtractIntCaseInsensitive(j, 'A', 'B'), JSONExtractInt(j, 'a', 'b') FROM t_json_native_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1;

SELECT '-- shared data and the shared variant';
CREATE TABLE t_json_native_shared_data (id UInt64, j JSON(max_dynamic_paths = 0)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_json_native_shared_variant (id UInt64, j JSON(max_dynamic_types = 1)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_shared_data VALUES (1, '{"a":{"b":1,"c":"x"},"arr":[1,2,3],"s":"str","d":"2020-01-01","dup":1,"dup.q":2,"":"empty","e":{"":3}}'), (2, '{"a":{"b":2},"s":5}');
INSERT INTO t_json_native_shared_variant VALUES (1, '{"a":{"b":1,"c":"x"},"arr":[1,2,3],"s":"str","d":"2020-01-01","dup":1,"dup.q":2,"":"empty","e":{"":3}}'), (2, '{"a":{"b":2},"s":5}');
INSERT INTO t_json_native_shared_data SELECT 3, ('{"m":{' || arrayStringConcat(arrayMap(i -> '"k' || toString(i) || '":"' || repeat(toString(i), 100) || '"', range(20)), ',') || '}}')::JSON;
SELECT 'shared data strings', arrayAll(x -> x.2 = repeat(substring(x.1, 2), 100), JSONExtractKeysAndValues(j, 'm', 'String')), arrayAll(x -> toString(x.2) = repeat(substring(x.1, 2), 100), JSONExtractKeysAndValuesRaw(j, 'm')), length(JSONExtractKeysAndValues(j, 'm', 'String')) FROM t_json_native_shared_data WHERE id = 3;
SELECT 'shared data', id, JSONExtractInt(j, 'a', 'b'), JSONExtractString(j, 'a', 'c'), JSONLength(j), JSONExtractKeys(j), JSONType(j, 's'), JSONExtractRaw(j, 's') AS r, dynamicType(r), JSONExtractString(j, 'd'), JSONExtractInt(j, 'dup', 'q'), JSONExtractInt(j, materialize('dup'), materialize('q')), JSONExtractArrayRaw(j, 'arr') FROM t_json_native_shared_data ORDER BY id;
SELECT 'shared variant', id, JSONExtractInt(j, 'a', 'b'), JSONExtractString(j, 'a', 'c'), JSONLength(j), JSONExtractKeys(j), JSONType(j, 's'), JSONExtractRaw(j, 's') AS r, dynamicType(r), JSONExtractString(j, 'd'), JSONExtractInt(j, 'dup', 'q'), JSONExtractInt(j, materialize('dup'), materialize('q')), JSONExtractArrayRaw(j, 'arr') FROM t_json_native_shared_variant ORDER BY id;
SELECT 'case insensitive dotted shared', id, JSONExtractIntCaseInsensitive(j, 'A.B') FROM t_json_native_shared_data ORDER BY id;
SELECT 'case insensitive overlap shared', id, JSONExtractIntCaseInsensitive(j, 'DUP.Q'), JSONExtractInt(j, 'dup.q') FROM t_json_native_shared_data ORDER BY id;
SELECT 'case insensitive split shared', id, JSONExtractIntCaseInsensitive(j, 'DUP', 'Q'), JSONExtractInt(j, 'dup', 'q') FROM t_json_native_shared_data ORDER BY id;
SELECT 'case insensitive overlap object', JSONExtractKeysCaseInsensitive(j, 'X.Y'), JSONExtractKeys(j, 'x.y'), JSONExtractIntCaseInsensitive(j, 'X.Y.Z'), JSONExtractInt(j, 'x.y.z') FROM (SELECT materialize('{"x":1,"x.y.z":3}'::JSON) AS j);

SELECT '-- Nullable(JSON)';
CREATE TABLE t_json_native_nullable (id UInt64, nj Nullable(JSON(ta Array(Int64)))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_native_nullable VALUES (1, '{"a":{"b":1},"ta":[1,2]}'), (2, NULL);
SELECT 'nullable', id, JSONExtractInt(nj, 'a', 'b'), JSONHas(nj), JSONHas(nj, 'ta'), JSONExtractRaw(nj, 'ta'), JSONExtractArrayRaw(nj, 'ta'), JSONType(nj, 'a') FROM t_json_native_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'nullable', id, JSONExtractInt(nj, 'a', 'b'), JSONHas(nj), JSONHas(nj, 'ta'), JSONExtractRaw(nj, 'ta'), JSONExtractArrayRaw(nj, 'ta'), JSONType(nj, 'a') FROM t_json_native_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
-- The null map subcolumn `nj.null` is a path of the JSON value, so the column is read whole.
SELECT 'nullable whole column', count() FROM (EXPLAIN QUERY TREE SELECT JSONExtractInt(nj, 'a', 'b') FROM t_json_native_nullable) WHERE explain ILIKE '%nj.@%';

DROP TABLE t_json_native;
DROP TABLE t_json_native_memory;
DROP TABLE t_json_native_shared_data;
DROP TABLE t_json_native_shared_variant;
DROP TABLE t_json_native_nullable;
DROP TABLE t_json_native_escaped;
DROP TABLE t_json_native_skip_null;
DROP TABLE t_json_native_skip_null_shared;
DROP TABLE t_json_native_float;
DROP TABLE t_json_native_conv;
