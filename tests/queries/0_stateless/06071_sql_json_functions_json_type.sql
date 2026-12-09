-- JSON_VALUE, JSON_QUERY and JSON_EXISTS on the JSON type read the subcolumns of a JSONPath of member accesses.

SET json_type_escape_dots_in_keys = 0, type_json_skip_null_typed_paths = 0, cast_string_to_dynamic_use_inference = 0;

DROP TABLE IF EXISTS t_sql_json_src;
DROP TABLE IF EXISTS t_sql_json_mt;
DROP TABLE IF EXISTS t_sql_json_mem;
DROP TABLE IF EXISTS t_sql_json_nullable;
DROP TABLE IF EXISTS t_sql_json_skip_null;
DROP TABLE IF EXISTS t_sql_json_overlap;
DROP TABLE IF EXISTS t_sql_json_prefixed;
DROP VIEW IF EXISTS v_sql_json;

CREATE TABLE t_sql_json_src (id UInt64, j JSON(t Int64, ts String, tn Nullable(Int64), ta Array(Int64), tt Tuple(x Int64, y JSON, `d.e` Int64), tj JSON(x Int64), tnj Nullable(JSON(x Int64)), tnt Nullable(Tuple(x Int64)), tm Map(String, Int64), `p.q` Int64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_src VALUES
    (1, '{"a":1, "A":"upper", "o":{"b":2, "c":"x"}, "arr":[1, 2], "objs":[{"k":1}], "bool":true, "nul":null, "select":5, "t":5, "ts":"s", "tn":7, "ta":[1, 2], "tt":{"x":3, "y":{"k":4}, "d.e":9}, "tj":{"x":1, "z":2}, "tnj":{"x":5, "o":{"q":1}}, "tnt":{"x":6}, "tm":{"k":1}, "p":{"q":8}}'),
    (2, '{"a":"str", "o":3, "tn":null, "tnj":null, "tnt":null}'),
    (3, '{"t":5, "t.b":7, "tt.nope":3, "tt.x.y":7, "o.b":"dotted", "tn.null":11}');
CREATE TABLE t_sql_json_mem AS t_sql_json_src ENGINE = Memory;
INSERT INTO t_sql_json_mem SELECT * FROM t_sql_json_src;

SELECT '-- (a) values, objects and presence';
CREATE VIEW v_sql_json AS
          SELECT '$' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.a' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.A' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.o' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.o.b' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$."o.b"' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$[''o''][''b'']' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.arr' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.objs' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.bool' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.nul' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.select' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.missing' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.t' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.t.b' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.ts' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tn' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tn.null' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.ta' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, '-' AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt.x' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt.y.k' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt.nope' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt."d.e"' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt.d.e' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tt.x.y' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tj' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tj.x' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tj.z' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnj' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnj.x' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnj.z' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnj.o' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnt' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, '-' AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tnt.x' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.tm' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, '-' AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.p' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src
UNION ALL SELECT '$.p.q' AS p, id, JSON_VALUE(j, p) AS v, dynamicType(v) AS vt, toString(JSON_QUERY(j, p)) AS q, JSON_EXISTS(j, p) AS e FROM t_sql_json_src;

SELECT * FROM v_sql_json ORDER BY p, id SETTINGS optimize_functions_to_subcolumns = 1;

SELECT '-- (e) the same rows without the rewrite, from MergeTree and Memory';
SELECT 'MergeTree', 0, sum(cityHash64(p, id, toString(v), vt, q, e)) FROM v_sql_json SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'MergeTree', 1, sum(cityHash64(p, id, toString(v), vt, q, e)) FROM v_sql_json SETTINGS optimize_functions_to_subcolumns = 1;
RENAME TABLE t_sql_json_src TO t_sql_json_mt, t_sql_json_mem TO t_sql_json_src;
SELECT 'Memory', 0, sum(cityHash64(p, id, toString(v), vt, q, e)) FROM v_sql_json SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'Memory', 1, sum(cityHash64(p, id, toString(v), vt, q, e)) FROM v_sql_json SETTINGS optimize_functions_to_subcolumns = 1;
RENAME TABLE t_sql_json_src TO t_sql_json_mem, t_sql_json_mt TO t_sql_json_src;
SELECT 'remote', id, JSON_VALUE(j, '$.o.b'), JSON_QUERY(j, '$.o'), JSON_EXISTS(j, '$.o'), JSON_VALUE(j, '$.tnj.x'), JSON_VALUE(j, '$.t') FROM remote('127.0.0.{1,2}', currentDatabase(), t_sql_json_src) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'remote', id, JSON_VALUE(j, '$.o.b'), JSON_QUERY(j, '$.o'), JSON_EXISTS(j, '$.o'), JSON_VALUE(j, '$.tnj.x'), JSON_VALUE(j, '$.t') FROM remote('127.0.0.{1,2}', currentDatabase(), t_sql_json_src) ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;

SELECT '-- (c) the same values as the accessors';
SELECT id, JSON_VALUE(j, '$.o.b'), j.o.b, JSON_QUERY(j, '$.o'), j.^o, JSON_EXISTS(j, '$.o'), isNotNull(j['o']), JSON_VALUE(j, '$.tj.x'), j.tj.x, JSON_VALUE(j, '$.tt.x.y'), j.tt.x.y, JSON_QUERY(j, '$.tt.x'), j.^tt.x FROM t_sql_json_src ORDER BY id;

SELECT '-- (b) not supported yet';
SELECT JSON_VALUE(j, '$.tm.k') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_EXISTS(j, '$.tm.k') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_QUERY(j, '$.tt') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_QUERY(j, '$.tm') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_VALUE(j, '$.arr[0]') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_QUERY(j, '$.arr[*]') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_EXISTS(j, '$.arr[0 to 1]') FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_VALUE(j, tuple('$.a', '$.o')) FROM t_sql_json_src; -- { serverError NOT_IMPLEMENTED }
SELECT JSON_VALUE(j, toString(id)) FROM t_sql_json_src; -- { serverError ILLEGAL_COLUMN }
SELECT JSON_QUERY(j, toString(id)) FROM t_sql_json_src; -- { serverError ILLEGAL_COLUMN }
SELECT JSON_VALUE(j, '$.[') FROM t_sql_json_src; -- { serverError BAD_ARGUMENTS }

SELECT '-- (d) only the subcolumn of the path is read';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.o.b') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.o.b,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$."o.b"') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.o.b,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$[''o''][''b'']') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.o.b,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, toLowCardinality('$.o.b')) FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.o.b,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, (SELECT '$.o.b')) FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.o.b,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_QUERY(j, '$.o') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.^`o`,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_EXISTS(j, '$.o') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%function_name: isNotNull%' OR explain ILIKE '%column_name: j.@`o`,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.t') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%function_name: _CAST%' OR explain ILIKE '%column_name: j.t,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tj.x') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tj.x,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tt.x') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tt.x,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tnj.x') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tnj.x,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tnt.x') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tnt.x,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_QUERY(j, '$.tnj.o') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tnj.^`o`,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_QUERY(j, '$.tj') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tj,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_QUERY(j, '$.t') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.^`t`,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tt.x.y') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.tt.x.y,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_QUERY(j, '$.tt.x') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.^`tt`.x,%';
-- The results the type decides are constants.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%CONSTANT id: %, constant_value: NULL, constant_value_type: Dynamic%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, (SELECT NULL::Nullable(String))) FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%CONSTANT id: %, constant_value: NULL, constant_value_type: Dynamic%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_EXISTS(j, '$.t') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%CONSTANT id: %, constant_value: UInt64_1, constant_value_type: UInt8%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_EXISTS(j, '$.tt.x.y') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%function_name: isNotNull%' OR explain ILIKE '%column_name: j.@`tt`.x.y,%';
SELECT count() FROM (EXPLAIN header = 1 SELECT JSON_VALUE(j, '$'), JSON_EXISTS(j, '$.t') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%Header: j%';
-- Not rewritten: `tn.null` is read as the null map of `tn` by the storage; strings would be parsed by the `_CAST` to `Dynamic`.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.tn.null') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j,%';
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.ts') FROM t_sql_json_src SETTINGS optimize_functions_to_subcolumns = 1, cast_string_to_dynamic_use_inference = 1) WHERE explain ILIKE '%column_name: j,%';

SELECT '-- shared data, shared variant, SHARED and LowCardinality typed paths';
CREATE TABLE t_sql_json_shared (id UInt64, js JSON(max_dynamic_paths = 0), jv JSON(max_dynamic_types = 1), jt JSON(SHARED s Int64, lc LowCardinality(String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_shared VALUES (1, '{"a":1, "o":{"b":"x"}}', '{"a":1}', '{"s":1, "lc":"u"}'), (2, '{"a":"s", "o":{"b":2}}', '{"a":"s"}', '{"s":2, "lc":"v"}');
SELECT id, JSON_VALUE(js, '$.o.b'), JSON_QUERY(js, '$.o'), JSON_EXISTS(js, '$.a'), JSON_VALUE(jv, '$.a'), dynamicType(JSON_VALUE(jv, '$.a')), JSON_VALUE(jt, '$.s'), JSON_VALUE(jt, '$.lc'), dynamicType(JSON_VALUE(jt, '$.lc')) FROM t_sql_json_shared ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, JSON_VALUE(js, '$.o.b'), JSON_QUERY(js, '$.o'), JSON_EXISTS(js, '$.a'), JSON_VALUE(jv, '$.a'), dynamicType(JSON_VALUE(jv, '$.a')), JSON_VALUE(jt, '$.s'), JSON_VALUE(jt, '$.lc'), dynamicType(JSON_VALUE(jt, '$.lc')) FROM t_sql_json_shared ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(js, '$.o.b'), JSON_VALUE(jt, '$.s') FROM t_sql_json_shared SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: js.o.b,%' OR explain ILIKE '%column_name: jt.s,%';
DROP TABLE t_sql_json_shared;

SELECT '-- (f) json_type_escape_dots_in_keys = 1';
CREATE TABLE t_sql_json_escaped (j JSON) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_sql_json_escaped SETTINGS json_type_escape_dots_in_keys = 1 VALUES ('{"a.b":1, "a":{"b":2}}');
SELECT JSON_VALUE(j, '$."a.b"'), JSON_VALUE(j, '$.a.b'), JSON_EXISTS(j, '$."a.b"') FROM t_sql_json_escaped SETTINGS json_type_escape_dots_in_keys = 1, optimize_functions_to_subcolumns = 0;
SELECT JSON_VALUE(j, '$."a.b"'), JSON_VALUE(j, '$.a.b'), JSON_EXISTS(j, '$."a.b"') FROM t_sql_json_escaped SETTINGS json_type_escape_dots_in_keys = 1, optimize_functions_to_subcolumns = 1;
DROP TABLE t_sql_json_escaped;

SELECT '-- (g) allow_simdjson = 0';
SELECT JSON_VALUE(j, '$.o.b'), JSON_QUERY(j, '$.o'), JSON_EXISTS(j, '$.o') FROM t_sql_json_src WHERE id = 1 SETTINGS allow_simdjson = 0;

SELECT '-- (h) a JSON value inside Dynamic is not supported yet';
SELECT toTypeName(JSON_VALUE(j['o'], '$.b')) FROM t_sql_json_src LIMIT 1;
SELECT JSON_VALUE(j['o'], '$.b') FROM t_sql_json_src WHERE id = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT JSON_VALUE(v, '$.a'), toTypeName(JSON_VALUE(v, '$.a')) FROM (SELECT '{"a":1}'::Variant(String, JSON) AS v);

SELECT '-- (i) Nullable(JSON)';
CREATE TABLE t_sql_json_nullable (id UInt64, nj Nullable(JSON(t Int64))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_nullable VALUES (1, '{"t":1, "a":2, "o":{"b":3}}'), (2, NULL);
SELECT id, JSON_VALUE(nj, '$.a'), JSON_VALUE(nj, '$.t'), JSON_QUERY(nj, '$.o'), JSON_EXISTS(nj, '$.o'), JSON_EXISTS(nj, '$.t'), JSON_QUERY(nj, '$'), nj.a, nj.t, nj.^o FROM t_sql_json_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, JSON_VALUE(nj, '$.a'), JSON_VALUE(nj, '$.t'), JSON_QUERY(nj, '$.o'), JSON_EXISTS(nj, '$.o'), JSON_EXISTS(nj, '$.t'), JSON_QUERY(nj, '$'), nj.a, nj.t, nj.^o FROM t_sql_json_nullable ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT toTypeName(JSON_VALUE(nj, '$.t')), toTypeName(JSON_QUERY(nj, '$.o')), toTypeName(JSON_EXISTS(nj, '$.o')) FROM t_sql_json_nullable LIMIT 1;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(nj, '$.a'), JSON_QUERY(nj, '$.o') FROM t_sql_json_nullable SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: nj.a,%' OR explain ILIKE '%column_name: nj.^`o`,%';
-- `nj.null` is the path `null`, so JSON_EXISTS reads the whole column.
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_EXISTS(nj, '$.o') FROM t_sql_json_nullable SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: nj,%';

SELECT '-- (k) type_json_skip_null_typed_paths';
CREATE TABLE t_sql_json_skip_null (id UInt64, j JSON(tn Nullable(Int64), `p.n` Nullable(Int64), tu Tuple(x Nullable(Int64)))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_skip_null VALUES (1, '{"tn":1, "p":{"n":2}, "tu":{"x":1}}'), (2, '{}'), (3, '{"tn.x":3, "p":{"m":4}}');
SELECT id, JSON_EXISTS(j, '$.tn'), JSONHas(j, 'tn'), JSON_EXISTS(j, '$.p'), JSONHas(j, 'p'), JSON_EXISTS(j, '$.tu.x') FROM t_sql_json_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 0, optimize_functions_to_subcolumns = 0;
SELECT id, JSON_EXISTS(j, '$.tn'), JSONHas(j, 'tn'), JSON_EXISTS(j, '$.p'), JSONHas(j, 'p'), JSON_EXISTS(j, '$.tu.x') FROM t_sql_json_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 0, optimize_functions_to_subcolumns = 1;
SELECT id, JSON_EXISTS(j, '$.tn'), JSONHas(j, 'tn'), JSON_EXISTS(j, '$.p'), JSONHas(j, 'p'), JSON_EXISTS(j, '$.tu.x') FROM t_sql_json_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1, optimize_functions_to_subcolumns = 0;
SELECT id, JSON_EXISTS(j, '$.tn'), JSONHas(j, 'tn'), JSON_EXISTS(j, '$.p'), JSONHas(j, 'p'), JSON_EXISTS(j, '$.tu.x') FROM t_sql_json_skip_null ORDER BY id SETTINGS type_json_skip_null_typed_paths = 1, optimize_functions_to_subcolumns = 1;
DROP TABLE t_sql_json_skip_null;

SELECT '-- (l) overlapping typed paths: the longest declared one, as for the accessors';
CREATE TABLE t_sql_json_overlap (id UInt64, j JSON(a JSON, `a.b` JSON(x Int64), s JSON, SHARED `s.t` Tuple(x Int64))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_overlap VALUES (1, '{"a":{"b":{"x":5, "y":6}}, "s":{"t":{"x":7}}}'), (2, '{}');
SELECT id, JSON_VALUE(j, '$.a.b.x'), j.a.b.x, JSON_VALUE(j, '$.a.b.y'), j.a.b.y, JSON_EXISTS(j, '$.a.b.y'), JSON_VALUE(j, '$.s.t.x'), j.s.t.x FROM t_sql_json_overlap ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, JSON_VALUE(j, '$.a.b.x'), j.a.b.x, JSON_VALUE(j, '$.a.b.y'), j.a.b.y, JSON_EXISTS(j, '$.a.b.y'), JSON_VALUE(j, '$.s.t.x'), j.s.t.x FROM t_sql_json_overlap ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT count() FROM (EXPLAIN QUERY TREE SELECT JSON_VALUE(j, '$.a.b.y') FROM t_sql_json_overlap SETTINGS optimize_functions_to_subcolumns = 1) WHERE explain ILIKE '%column_name: j.a.b.y,%';
DROP TABLE t_sql_json_overlap;

SELECT '-- (m) typed paths named like the sub-object and the combined subcolumns of a path';
CREATE TABLE t_sql_json_prefixed (id UInt64, j JSON("^`a`" Int64, "@`a`" Nullable(Int64))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_sql_json_prefixed VALUES (1, '{"a":{"b":1}, "^`a`":42}'), (2, '{}');
SELECT id, JSON_QUERY(j, '$.a'), JSON_EXISTS(j, '$.a'), JSON_VALUE(j, '$.a.b') FROM t_sql_json_prefixed ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, JSON_QUERY(j, '$.a'), JSON_EXISTS(j, '$.a'), JSON_VALUE(j, '$.a.b') FROM t_sql_json_prefixed ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT toTypeName(JSON_QUERY(j, '$.a')) FROM t_sql_json_prefixed LIMIT 1;
DROP TABLE t_sql_json_prefixed;

SELECT '-- (n) a long JSONPath of member accesses';
WITH '{}'::JSON AS j, concat('$', repeat('.a', 20000)) AS p SELECT JSON_VALUE(j, p), JSON_QUERY(j, p), JSON_EXISTS(j, p) SETTINGS log_comment = '06071_long_json_path';
SYSTEM FLUSH LOGS query_log;
SELECT memory_usage < 100000000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06071_long_json_path';

SELECT '-- (j) String input is unchanged';
SELECT JSON_VALUE(s, '$.a'), toTypeName(JSON_VALUE(s, '$.a')), JSON_QUERY(s, '$.a'), JSON_EXISTS(s, '$.a'), toTypeName(JSON_EXISTS(s, '$.a')) FROM (SELECT arrayJoin(['{"a":1}', NULL])::Nullable(String) AS s);
SELECT JSON_VALUE(s, '$.a'), toTypeName(JSON_VALUE(s, '$.a')) FROM (SELECT '{"a":1}'::LowCardinality(String) AS s);
SELECT JSON_VALUE(d, '$.a'), toTypeName(JSON_VALUE(d, '$.a')) FROM (SELECT '{"a":1}'::String::Dynamic AS d);
SELECT JSON_VALUE(NULL, '$.a'), JSON_EXISTS('{"a":1}', NULL);

DROP VIEW v_sql_json;
DROP TABLE t_sql_json_nullable;
DROP TABLE t_sql_json_mem;
DROP TABLE t_sql_json_src;
