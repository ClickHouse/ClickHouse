-- Tags: no-fasttest
-- no-fasttest: JSONRemove requires RapidJSON

-- JSONRemove on a value of the JSON data type returns the same JSON type.
-- Each comparison counts the rows where the result differs from CAST(JSONRemove(CAST(j AS String), path), toTypeName(j)).

SET json_type_escape_dots_in_keys = 0;

DROP TABLE IF EXISTS t_remove;
CREATE TABLE t_remove (id UInt32, j JSON(max_dynamic_paths = 3, `a.b` UInt32, c Nullable(String))) ENGINE = Memory;
INSERT INTO t_remove VALUES
    (1, '{"a":{"b":7,"x":1},"a-c":"s","d":[1,null,3],"e":[{"f":1,"g":[{"h":"q"}]},{"f":2}],"z":{"y":[[1,2],[3]]},"k1":1,"k2":2.5,"k3":true}'),
    (2, '{"c":"str","k4":"2020-01-01","k5":"2020-01-01 00:00:00","n":null}'),
    (3, '{}'),
    (4, '{"a":{"x":"y"},"d":"not an array","e":[{"f":[{"g":1},2]}],"k6":{"m":[{"n":1,"o":2}]},"k7":[1,"x",{"b":1}]}'),
    (5, '{"":1,"e":{"":[1,2]},"v":1,"v.w":[1,2]}');

SELECT 'typed, dynamic and shared data paths';
SELECT id, JSONDynamicPaths(j), JSONSharedDataPaths(j) FROM t_remove ORDER BY id;

SELECT 'results';
SELECT '$.a', id, JSONRemove(j, '$.a') FROM t_remove ORDER BY id;
SELECT '$.a.b', id, JSONRemove(j, '$.a.b') FROM t_remove ORDER BY id;
SELECT '$.c', id, JSONRemove(j, '$.c') FROM t_remove ORDER BY id;
SELECT '$.d[1]', id, JSONRemove(j, '$.d[1]') FROM t_remove ORDER BY id;
SELECT '$.e[0].f', id, JSONRemove(j, '$.e[0].f') FROM t_remove ORDER BY id;
SELECT '$.k6.m[0].n', id, JSONRemove(j, '$.k6.m[0].n') FROM t_remove ORDER BY id;
SELECT '$.v', id, JSONRemove(j, '$.v') FROM t_remove ORDER BY id;

SELECT 'compare with the formula';
SELECT '$.a', countIf(toString(JSONRemove(j, '$.a')) != toString(CAST(JSONRemove(j::String, '$.a'), toTypeName(j)))) FROM t_remove;
SELECT '$.a.b', countIf(toString(JSONRemove(j, '$.a.b')) != toString(CAST(JSONRemove(j::String, '$.a.b'), toTypeName(j)))) FROM t_remove;
SELECT '$.a.x', countIf(toString(JSONRemove(j, '$.a.x')) != toString(CAST(JSONRemove(j::String, '$.a.x'), toTypeName(j)))) FROM t_remove;
SELECT '$.c', countIf(toString(JSONRemove(j, '$.c')) != toString(CAST(JSONRemove(j::String, '$.c'), toTypeName(j)))) FROM t_remove;
SELECT '$."a-c"', countIf(toString(JSONRemove(j, '$."a-c"')) != toString(CAST(JSONRemove(j::String, '$."a-c"'), toTypeName(j)))) FROM t_remove;
SELECT '$.d', countIf(toString(JSONRemove(j, '$.d')) != toString(CAST(JSONRemove(j::String, '$.d'), toTypeName(j)))) FROM t_remove;
SELECT '$.d[1]', countIf(toString(JSONRemove(j, '$.d[1]')) != toString(CAST(JSONRemove(j::String, '$.d[1]'), toTypeName(j)))) FROM t_remove;
SELECT '$.d[5]', countIf(toString(JSONRemove(j, '$.d[5]')) != toString(CAST(JSONRemove(j::String, '$.d[5]'), toTypeName(j)))) FROM t_remove;
SELECT '$.e', countIf(toString(JSONRemove(j, '$.e')) != toString(CAST(JSONRemove(j::String, '$.e'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0]', countIf(toString(JSONRemove(j, '$.e[0]')) != toString(CAST(JSONRemove(j::String, '$.e[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[1].f', countIf(toString(JSONRemove(j, '$.e[1].f')) != toString(CAST(JSONRemove(j::String, '$.e[1].f'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0].f', countIf(toString(JSONRemove(j, '$.e[0].f')) != toString(CAST(JSONRemove(j::String, '$.e[0].f'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0].g[0].h', countIf(toString(JSONRemove(j, '$.e[0].g[0].h')) != toString(CAST(JSONRemove(j::String, '$.e[0].g[0].h'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0].g[0]', countIf(toString(JSONRemove(j, '$.e[0].g[0]')) != toString(CAST(JSONRemove(j::String, '$.e[0].g[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0].f[0].g', countIf(toString(JSONRemove(j, '$.e[0].f[0].g')) != toString(CAST(JSONRemove(j::String, '$.e[0].f[0].g'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[0].f[1]', countIf(toString(JSONRemove(j, '$.e[0].f[1]')) != toString(CAST(JSONRemove(j::String, '$.e[0].f[1]'), toTypeName(j)))) FROM t_remove;
SELECT '$.e[5].f', countIf(toString(JSONRemove(j, '$.e[5].f')) != toString(CAST(JSONRemove(j::String, '$.e[5].f'), toTypeName(j)))) FROM t_remove;
SELECT '$.z', countIf(toString(JSONRemove(j, '$.z')) != toString(CAST(JSONRemove(j::String, '$.z'), toTypeName(j)))) FROM t_remove;
SELECT '$.z.y', countIf(toString(JSONRemove(j, '$.z.y')) != toString(CAST(JSONRemove(j::String, '$.z.y'), toTypeName(j)))) FROM t_remove;
SELECT '$.z.y[0]', countIf(toString(JSONRemove(j, '$.z.y[0]')) != toString(CAST(JSONRemove(j::String, '$.z.y[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$.z.y[0][1]', countIf(toString(JSONRemove(j, '$.z.y[0][1]')) != toString(CAST(JSONRemove(j::String, '$.z.y[0][1]'), toTypeName(j)))) FROM t_remove;
SELECT '$.k4', countIf(toString(JSONRemove(j, '$.k4')) != toString(CAST(JSONRemove(j::String, '$.k4'), toTypeName(j)))) FROM t_remove;
SELECT '$.k5', countIf(toString(JSONRemove(j, '$.k5')) != toString(CAST(JSONRemove(j::String, '$.k5'), toTypeName(j)))) FROM t_remove;
SELECT '$.k6', countIf(toString(JSONRemove(j, '$.k6')) != toString(CAST(JSONRemove(j::String, '$.k6'), toTypeName(j)))) FROM t_remove;
SELECT '$.k6.m[0].n', countIf(toString(JSONRemove(j, '$.k6.m[0].n')) != toString(CAST(JSONRemove(j::String, '$.k6.m[0].n'), toTypeName(j)))) FROM t_remove;
SELECT '$.k7[2].b', countIf(toString(JSONRemove(j, '$.k7[2].b')) != toString(CAST(JSONRemove(j::String, '$.k7[2].b'), toTypeName(j)))) FROM t_remove;
SELECT '$.k7[1]', countIf(toString(JSONRemove(j, '$.k7[1]')) != toString(CAST(JSONRemove(j::String, '$.k7[1]'), toTypeName(j)))) FROM t_remove;
SELECT '$.a[0]', countIf(toString(JSONRemove(j, '$.a[0]')) != toString(CAST(JSONRemove(j::String, '$.a[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$.d.x', countIf(toString(JSONRemove(j, '$.d.x')) != toString(CAST(JSONRemove(j::String, '$.d.x'), toTypeName(j)))) FROM t_remove;
SELECT '$.missing', countIf(toString(JSONRemove(j, '$.missing')) != toString(CAST(JSONRemove(j::String, '$.missing'), toTypeName(j)))) FROM t_remove;
SELECT '$.k1.x', countIf(toString(JSONRemove(j, '$.k1.x')) != toString(CAST(JSONRemove(j::String, '$.k1.x'), toTypeName(j)))) FROM t_remove;
SELECT '$.e.f', countIf(toString(JSONRemove(j, '$.e.f')) != toString(CAST(JSONRemove(j::String, '$.e.f'), toTypeName(j)))) FROM t_remove;
SELECT '$[0]', countIf(toString(JSONRemove(j, '$[0]')) != toString(CAST(JSONRemove(j::String, '$[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$[0].a', countIf(toString(JSONRemove(j, '$[0].a')) != toString(CAST(JSONRemove(j::String, '$[0].a'), toTypeName(j)))) FROM t_remove;
SELECT '$.v', countIf(toString(JSONRemove(j, '$.v')) != toString(CAST(JSONRemove(j::String, '$.v'), toTypeName(j)))) FROM t_remove;
SELECT '$.v.w', countIf(toString(JSONRemove(j, '$.v.w')) != toString(CAST(JSONRemove(j::String, '$.v.w'), toTypeName(j)))) FROM t_remove;
SELECT '$.v.w[0]', countIf(toString(JSONRemove(j, '$.v.w[0]')) != toString(CAST(JSONRemove(j::String, '$.v.w[0]'), toTypeName(j)))) FROM t_remove;
SELECT '$.v[0]', countIf(toString(JSONRemove(j, '$.v[0]')) != toString(CAST(JSONRemove(j::String, '$.v[0]'), toTypeName(j)))) FROM t_remove;

SELECT 'several paths';
SELECT countIf(toString(JSONRemove(j, '$.d[0]', '$.d[0]', '$.e[0].f', '$.a')) != toString(CAST(JSONRemove(j::String, '$.d[0]', '$.d[0]', '$.e[0].f', '$.a'), toTypeName(j)))) FROM t_remove;
SELECT countIf(toString(JSONRemove(j, '$.v', '$.e[0]', '$.z.y[1]', '$.k7[2].b')) != toString(CAST(JSONRemove(j::String, '$.v', '$.e[0]', '$.z.y[1]', '$.k7[2].b'), toTypeName(j)))) FROM t_remove;
SELECT 'dynamic path', countIf(toString(JSONRemove(j, '$.d.x', '$.d[0]', '$.d[0]')) != toString(CAST(JSONRemove(j::String, '$.d.x', '$.d[0]', '$.d[0]'), toTypeName(j)))) FROM t_remove;
-- Every value is read back once, after all the paths, as by the cast of the formula.
DROP TABLE IF EXISTS t_remove_overlap;
CREATE TABLE t_remove_overlap (j JSON(t Tuple(Int64, String), u Tuple(String, Int64), w Tuple(String, Int64, String), a Array(Tuple(Int64, String)), n JSON(t Tuple(Int64, String)))) ENGINE = Memory;
INSERT INTO t_remove_overlap VALUES ('{"t":[1,"a"],"u":["b",2],"w":["c",3,"d"],"a":[[4,"e"],[5,"f"]],"n":{"t":[6,"g"]},"k":[1,[2,3]]}');
SELECT '$.t[0], $.t', toString(JSONRemove(j, '$.t[0]', '$.t')) = toString(CAST(JSONRemove(j::String, '$.t[0]', '$.t'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.t, $.t[0]', toString(JSONRemove(j, '$.t', '$.t[0]')) = toString(CAST(JSONRemove(j::String, '$.t', '$.t[0]'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.u, $.u[0]', toString(JSONRemove(j, '$.u', '$.u[0]')) = toString(CAST(JSONRemove(j::String, '$.u', '$.u[0]'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.w[1], $.w[1]', toString(JSONRemove(j, '$.w[1]', '$.w[1]')) = toString(CAST(JSONRemove(j::String, '$.w[1]', '$.w[1]'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.a[0][0], $.a[0]', toString(JSONRemove(j, '$.a[0][0]', '$.a[0]')) = toString(CAST(JSONRemove(j::String, '$.a[0][0]', '$.a[0]'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.n.t[0], $.n.t', toString(JSONRemove(j, '$.n.t[0]', '$.n.t')) = toString(CAST(JSONRemove(j::String, '$.n.t[0]', '$.n.t'), toTypeName(j))) FROM t_remove_overlap;
SELECT '$.k[1][0], $.k[0]', toString(JSONRemove(j, '$.k[1][0]', '$.k[0]')) = toString(CAST(JSONRemove(j::String, '$.k[1][0]', '$.k[0]'), toTypeName(j))) FROM t_remove_overlap;
SELECT JSONRemove(j, '$.w[1]', '$.w[1]').w, JSONRemove(j, '$.a[0][0]', '$.a[0]').a FROM t_remove_overlap;

SELECT 'typed paths';
DROP TABLE IF EXISTS t_remove_typed;
CREATE TABLE t_remove_typed (id UInt32, j JSON(t Tuple(x Int64, y String), m Map(String, Array(Int64)), tj JSON(x Int64), arr Array(JSON), d Dynamic, dt DateTime64(3, 'UTC'), dec Decimal(18, 3), big Int128, f32 Float32)) ENGINE = Memory;
INSERT INTO t_remove_typed VALUES
    (1, '{"t":{"x":1,"y":"a"},"m":{"k1":[1,2],"k2":[3]},"tj":{"x":5,"y":6,"z":[1,2]},"arr":[{"x":1,"y":2},{"x":3}],"d":{"x":1,"y":[1,2]},"dt":"2020-01-01 00:00:00.123","dec":1.5,"big":"170141183460469231731687303715884105727","f32":0.1}'),
    (2, '{"d":[1,2,3],"tj":{"y":{"w":1}}}'),
    (3, '{"d":"s"}');
SELECT '$.t.x', id, JSONRemove(j, '$.t.x') FROM t_remove_typed ORDER BY id;
SELECT '$.m.k1[0]', id, JSONRemove(j, '$.m.k1[0]') FROM t_remove_typed ORDER BY id;
SELECT '$.tj.y.w', id, JSONRemove(j, '$.tj.y.w') FROM t_remove_typed ORDER BY id;
SELECT '$.d.x', id, JSONRemove(j, '$.d.x') FROM t_remove_typed ORDER BY id;
SELECT '$.t', countIf(toString(JSONRemove(j, '$.t')) != toString(CAST(JSONRemove(j::String, '$.t'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.t.x', countIf(toString(JSONRemove(j, '$.t.x')) != toString(CAST(JSONRemove(j::String, '$.t.x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.t.y', countIf(toString(JSONRemove(j, '$.t.y')) != toString(CAST(JSONRemove(j::String, '$.t.y'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.m', countIf(toString(JSONRemove(j, '$.m')) != toString(CAST(JSONRemove(j::String, '$.m'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.m.k1', countIf(toString(JSONRemove(j, '$.m.k1')) != toString(CAST(JSONRemove(j::String, '$.m.k1'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.m.k1[0]', countIf(toString(JSONRemove(j, '$.m.k1[0]')) != toString(CAST(JSONRemove(j::String, '$.m.k1[0]'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.tj', countIf(toString(JSONRemove(j, '$.tj')) != toString(CAST(JSONRemove(j::String, '$.tj'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.tj.x', countIf(toString(JSONRemove(j, '$.tj.x')) != toString(CAST(JSONRemove(j::String, '$.tj.x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.tj.y', countIf(toString(JSONRemove(j, '$.tj.y')) != toString(CAST(JSONRemove(j::String, '$.tj.y'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.tj.y.w', countIf(toString(JSONRemove(j, '$.tj.y.w')) != toString(CAST(JSONRemove(j::String, '$.tj.y.w'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.tj.z[0]', countIf(toString(JSONRemove(j, '$.tj.z[0]')) != toString(CAST(JSONRemove(j::String, '$.tj.z[0]'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.arr', countIf(toString(JSONRemove(j, '$.arr')) != toString(CAST(JSONRemove(j::String, '$.arr'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.arr[0]', countIf(toString(JSONRemove(j, '$.arr[0]')) != toString(CAST(JSONRemove(j::String, '$.arr[0]'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.arr[0].x', countIf(toString(JSONRemove(j, '$.arr[0].x')) != toString(CAST(JSONRemove(j::String, '$.arr[0].x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.arr[1].x', countIf(toString(JSONRemove(j, '$.arr[1].x')) != toString(CAST(JSONRemove(j::String, '$.arr[1].x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.arr.x', countIf(toString(JSONRemove(j, '$.arr.x')) != toString(CAST(JSONRemove(j::String, '$.arr.x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.d', countIf(toString(JSONRemove(j, '$.d')) != toString(CAST(JSONRemove(j::String, '$.d'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.d.x', countIf(toString(JSONRemove(j, '$.d.x')) != toString(CAST(JSONRemove(j::String, '$.d.x'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.d.y[0]', countIf(toString(JSONRemove(j, '$.d.y[0]')) != toString(CAST(JSONRemove(j::String, '$.d.y[0]'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.d[0]', countIf(toString(JSONRemove(j, '$.d[0]')) != toString(CAST(JSONRemove(j::String, '$.d[0]'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.dt', countIf(toString(JSONRemove(j, '$.dt')) != toString(CAST(JSONRemove(j::String, '$.dt'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.dec', countIf(toString(JSONRemove(j, '$.dec')) != toString(CAST(JSONRemove(j::String, '$.dec'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.big', countIf(toString(JSONRemove(j, '$.big')) != toString(CAST(JSONRemove(j::String, '$.big'), toTypeName(j)))) FROM t_remove_typed;
SELECT '$.f32', countIf(toString(JSONRemove(j, '$.f32')) != toString(CAST(JSONRemove(j::String, '$.f32'), toTypeName(j)))) FROM t_remove_typed;
SELECT 'result type', toTypeName(JSONRemove(j, '$.t')) = toTypeName(j) FROM t_remove_typed LIMIT 1;

SELECT 'typed Variant, Float64 and Int256 paths';
DROP TABLE IF EXISTS t_remove_typed_more;
CREATE TABLE t_remove_typed_more (id UInt32, j JSON(v Variant(Array(Int64), String, Tuple(x Int64, y String)), f Float64, b Int256)) ENGINE = Memory;
INSERT INTO t_remove_typed_more VALUES
    (1, '{"v":[1,2,3],"f":1.5,"b":-1,"k":[1,2]}'),
    (2, '{"v":"s","f":9007199254740992,"b":"57896044618658097711785492504343953926634992332820282019728792003956564819967"}'),
    (3, '{"v":{"x":1,"y":"a"},"f":-2.5}'),
    (4, '{}'),
    (5, '{"f":"18446744073709551616"}');
SELECT id, variantType(j.v), JSONRemove(j, '$.v[0]'), JSONRemove(j, '$.v.x') FROM t_remove_typed_more ORDER BY id;
SELECT '$.v', countIf(toString(JSONRemove(j, '$.v')) != toString(CAST(JSONRemove(j::String, '$.v'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.v[0]', countIf(toString(JSONRemove(j, '$.v[0]')) != toString(CAST(JSONRemove(j::String, '$.v[0]'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.v[5]', countIf(toString(JSONRemove(j, '$.v[5]')) != toString(CAST(JSONRemove(j::String, '$.v[5]'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.v.x', countIf(toString(JSONRemove(j, '$.v.x')) != toString(CAST(JSONRemove(j::String, '$.v.x'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.v.y', countIf(toString(JSONRemove(j, '$.v.y')) != toString(CAST(JSONRemove(j::String, '$.v.y'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.f', countIf(toString(JSONRemove(j, '$.f')) != toString(CAST(JSONRemove(j::String, '$.f'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.b', countIf(toString(JSONRemove(j, '$.b')) != toString(CAST(JSONRemove(j::String, '$.b'), toTypeName(j)))) FROM t_remove_typed_more;
SELECT '$.k[0]', countIf(toString(JSONRemove(j, '$.k[0]')) != toString(CAST(JSONRemove(j::String, '$.k[0]'), toTypeName(j)))) FROM t_remove_typed_more;

SELECT 'values of different types in the shared variant of Dynamic';
DROP TABLE IF EXISTS t_remove_variant;
CREATE TABLE t_remove_variant (id UInt32, j JSON(max_dynamic_types = 1)) ENGINE = Memory;
INSERT INTO t_remove_variant VALUES (1, '{"p": 1}'), (2, '{"p": [1, 2]}'), (3, '{"p": [{"q": 1, "r": [true, 2.5]}]}'), (4, '{"p": "s"}');
SELECT id, dynamicType(j.p), isDynamicElementInSharedData(j.p), JSONRemove(j, '$.p[0]'), JSONRemove(j, '$.p[0].r[1]') FROM t_remove_variant ORDER BY id;
SELECT '$.p', countIf(toString(JSONRemove(j, '$.p')) != toString(CAST(JSONRemove(j::String, '$.p'), toTypeName(j)))) FROM t_remove_variant;
SELECT '$.p[0]', countIf(toString(JSONRemove(j, '$.p[0]')) != toString(CAST(JSONRemove(j::String, '$.p[0]'), toTypeName(j)))) FROM t_remove_variant;
SELECT '$.p[1]', countIf(toString(JSONRemove(j, '$.p[1]')) != toString(CAST(JSONRemove(j::String, '$.p[1]'), toTypeName(j)))) FROM t_remove_variant;
SELECT '$.p[0].q', countIf(toString(JSONRemove(j, '$.p[0].q')) != toString(CAST(JSONRemove(j::String, '$.p[0].q'), toTypeName(j)))) FROM t_remove_variant;
SELECT '$.p[0].r[1]', countIf(toString(JSONRemove(j, '$.p[0].r[1]')) != toString(CAST(JSONRemove(j::String, '$.p[0].r[1]'), toTypeName(j)))) FROM t_remove_variant;
SELECT 'several paths', countIf(toString(JSONRemove(j, '$.p.x', '$.p[0].q', '$.p[1]')) != toString(CAST(JSONRemove(j::String, '$.p.x', '$.p[0].q', '$.p[1]'), toTypeName(j)))) FROM t_remove_variant;

SELECT 'everything in shared data';
SELECT '$.a', countIf(toString(JSONRemove(j, '$.a')) != toString(CAST(JSONRemove(j::String, '$.a'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT '$.a.x', countIf(toString(JSONRemove(j, '$.a.x')) != toString(CAST(JSONRemove(j::String, '$.a.x'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT '$.d[1]', countIf(toString(JSONRemove(j, '$.d[1]')) != toString(CAST(JSONRemove(j::String, '$.d[1]'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT '$.e[0].f', countIf(toString(JSONRemove(j, '$.e[0].f')) != toString(CAST(JSONRemove(j::String, '$.e[0].f'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT '$.z.y[0][1]', countIf(toString(JSONRemove(j, '$.z.y[0][1]')) != toString(CAST(JSONRemove(j::String, '$.z.y[0][1]'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT '$.v', countIf(toString(JSONRemove(j, '$.v')) != toString(CAST(JSONRemove(j::String, '$.v'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);
SELECT 'several paths', countIf(toString(JSONRemove(j, '$.d.x', '$.d[0]', '$.d[0]', '$.z.y[0][0]', '$.z.y[1]')) != toString(CAST(JSONRemove(j::String, '$.d.x', '$.d[0]', '$.d[0]', '$.z.y[0][0]', '$.z.y[1]'), toTypeName(j)))) FROM (SELECT j::JSON(max_dynamic_paths = 0) AS j FROM t_remove);

-- RapidJSON reads the Int128 maximum as a double, so the formula cannot cast it back.
SELECT 'RapidJSON';
SELECT '$.d[1]', countIf(toString(JSONRemove(j, '$.d[1]')) != toString(CAST(JSONRemove(j::String, '$.d[1]'), toTypeName(j)))) FROM t_remove SETTINGS allow_simdjson = 0;
SELECT '$.e[0].f', countIf(toString(JSONRemove(j, '$.e[0].f')) != toString(CAST(JSONRemove(j::String, '$.e[0].f'), toTypeName(j)))) FROM t_remove SETTINGS allow_simdjson = 0;
SELECT '$.a', countIf(toString(JSONRemove(j, '$.a')) != toString(CAST(JSONRemove(j::String, '$.a'), toTypeName(j)))) FROM t_remove SETTINGS allow_simdjson = 0;
SELECT '$.t.x', countIf(toString(JSONRemove(j, '$.t.x')) != toString(CAST(JSONRemove(j::String, '$.t.x'), toTypeName(j)))) FROM (SELECT JSONRemove(j, '$.big') AS j FROM t_remove_typed) SETTINGS allow_simdjson = 0;
SELECT '$.m.k1[0]', countIf(toString(JSONRemove(j, '$.m.k1[0]')) != toString(CAST(JSONRemove(j::String, '$.m.k1[0]'), toTypeName(j)))) FROM (SELECT JSONRemove(j, '$.big') AS j FROM t_remove_typed) SETTINGS allow_simdjson = 0;
SELECT '$.arr[0].x', countIf(toString(JSONRemove(j, '$.arr[0].x')) != toString(CAST(JSONRemove(j::String, '$.arr[0].x'), toTypeName(j)))) FROM (SELECT JSONRemove(j, '$.big') AS j FROM t_remove_typed) SETTINGS allow_simdjson = 0;

-- RapidJSON reads an integer above 2^64 as a double, so allow_simdjson decides the value a path rewrites; the formula uses the same parser.
SELECT 'parser of a rewritten value';
SET allow_simdjson = 1;
DROP TABLE IF EXISTS t_remove_parser;
CREATE TABLE t_remove_parser (id UInt32, j JSON(a Array(Int128))) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_remove_parser SELECT number, '{"a":[1,1267650600228229401496703205377]}' FROM numbers(3);
SELECT toString(JSONRemove(j, '$.a[0]')) FROM t_remove_parser WHERE id = 0 SETTINGS allow_simdjson = 1;
SELECT toString(JSONRemove(j, '$.a[0]')) = '{"a":[1267650600228229401496703205377]}' FROM t_remove_parser WHERE id = 0 SETTINGS allow_simdjson = 0;
SELECT countIf(toString(JSONRemove(j, '$.a[0]')) != toString(CAST(JSONRemove(j::String, '$.a[0]'), toTypeName(j)))) FROM t_remove_parser SETTINGS allow_simdjson = 1;
SELECT countIf(toString(JSONRemove(j, '$.a[0]')) != toString(CAST(JSONRemove(j::String, '$.a[0]'), toTypeName(j)))) FROM t_remove_parser SETTINGS allow_simdjson = 0;
-- The query condition cache keeps the two parsers apart: the first query caches "no match" for every granule.
SELECT count() FROM t_remove_parser WHERE startsWith(toString(JSONRemove(j, '$.a[0]')), '{"a":[1267650600228229401496703205377]') SETTINGS use_query_condition_cache = 1, allow_simdjson = 0;
SELECT count() FROM t_remove_parser WHERE startsWith(toString(JSONRemove(j, '$.a[0]')), '{"a":[1267650600228229401496703205377]') SETTINGS use_query_condition_cache = 1, allow_simdjson = 1;

-- With escaping, the key a.b is stored as a%2Eb and written as a.b, so the result is the formula for every member name.
SELECT 'escaped dots in keys';
SET json_type_escape_dots_in_keys = 1;
DROP TABLE IF EXISTS t_remove_escaped;
CREATE TABLE t_remove_escaped (j JSON(max_dynamic_paths = 2, `t%2Eu` UInt32, m Map(String, Int64))) ENGINE = Memory;
INSERT INTO t_remove_escaped VALUES ('{"t.u":5,"a.b":1,"s.h":{"x":1},"k.l":2,"arr":[{"a.b":1,"k":2}],"m":{"a%2Eb":1,"a.b":2}}');
SELECT JSONDynamicPaths(j), JSONSharedDataPaths(j) FROM t_remove_escaped;
SELECT '$["a.b"]', JSONRemove(j, '$["a.b"]') FROM t_remove_escaped;
SELECT '$.m["a%2Eb"]', JSONRemove(j, '$.m["a%2Eb"]') FROM t_remove_escaped;
SELECT '$["t.u"]', countIf(toString(JSONRemove(j, '$["t.u"]')) != toString(CAST(JSONRemove(j::String, '$["t.u"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["a.b"]', countIf(toString(JSONRemove(j, '$["a.b"]')) != toString(CAST(JSONRemove(j::String, '$["a.b"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["s.h"].x', countIf(toString(JSONRemove(j, '$["s.h"].x')) != toString(CAST(JSONRemove(j::String, '$["s.h"].x'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["k.l"]', countIf(toString(JSONRemove(j, '$["k.l"]')) != toString(CAST(JSONRemove(j::String, '$["k.l"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$.arr[0]["a.b"]', countIf(toString(JSONRemove(j, '$.arr[0]["a.b"]')) != toString(CAST(JSONRemove(j::String, '$.arr[0]["a.b"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["t%2Eu"]', countIf(toString(JSONRemove(j, '$["t%2Eu"]')) != toString(CAST(JSONRemove(j::String, '$["t%2Eu"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["a%2Eb"]', countIf(toString(JSONRemove(j, '$["a%2Eb"]')) != toString(CAST(JSONRemove(j::String, '$["a%2Eb"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$["k%2El"]', countIf(toString(JSONRemove(j, '$["k%2El"]')) != toString(CAST(JSONRemove(j::String, '$["k%2El"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$.arr[0]["a%2Eb"]', countIf(toString(JSONRemove(j, '$.arr[0]["a%2Eb"]')) != toString(CAST(JSONRemove(j::String, '$.arr[0]["a%2Eb"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$.m["a%2Eb"]', countIf(toString(JSONRemove(j, '$.m["a%2Eb"]')) != toString(CAST(JSONRemove(j::String, '$.m["a%2Eb"]'), toTypeName(j)))) FROM t_remove_escaped;
SELECT '$.m["a.b"]', countIf(toString(JSONRemove(j, '$.m["a.b"]')) != toString(CAST(JSONRemove(j::String, '$.m["a.b"]'), toTypeName(j)))) FROM t_remove_escaped;

-- A %2E or %25 in a key is escaped as well. The second row is stored without escaping, so its keys p%25 and r%25 are written as p% and r%.
DROP TABLE IF EXISTS t_remove_percent;
CREATE TABLE t_remove_percent (id UInt32, j JSON(max_dynamic_paths = 2)) ENGINE = Memory;
INSERT INTO t_remove_percent VALUES (1, '{"a%2Eb":1,"k%2El":{"x":1,"y":2},"q%25":3,"q.":4}');
INSERT INTO t_remove_percent SETTINGS json_type_escape_dots_in_keys = 0 VALUES (2, '{"p%25":1,"r%25":{"x":1,"y":2},"s":3}');
SELECT id, JSONDynamicPaths(j), JSONSharedDataPaths(j), j FROM t_remove_percent ORDER BY id;
SELECT id, JSONRemove(j, '$["a%2Eb"]', '$["q%25"]', '$["p%"]', '$["r%"].y') FROM t_remove_percent ORDER BY id;
SELECT '$["a%2Eb"]', countIf(toString(JSONRemove(j, '$["a%2Eb"]')) != toString(CAST(JSONRemove(j::String, '$["a%2Eb"]'), toTypeName(j)))) FROM t_remove_percent;
SELECT '$["k%2El"].x', countIf(toString(JSONRemove(j, '$["k%2El"].x')) != toString(CAST(JSONRemove(j::String, '$["k%2El"].x'), toTypeName(j)))) FROM t_remove_percent;
SELECT '$["q%25"]', countIf(toString(JSONRemove(j, '$["q%25"]')) != toString(CAST(JSONRemove(j::String, '$["q%25"]'), toTypeName(j)))) FROM t_remove_percent;
SELECT '$["p%"]', countIf(toString(JSONRemove(j, '$["p%"]')) != toString(CAST(JSONRemove(j::String, '$["p%"]'), toTypeName(j)))) FROM t_remove_percent;
SELECT '$["r%"].y', countIf(toString(JSONRemove(j, '$["r%"].y')) != toString(CAST(JSONRemove(j::String, '$["r%"].y'), toTypeName(j)))) FROM t_remove_percent;
SELECT '$["p%25"]', countIf(toString(JSONRemove(j, '$["p%25"]')) != toString(CAST(JSONRemove(j::String, '$["p%25"]'), toTypeName(j)))) FROM t_remove_percent;
SET json_type_escape_dots_in_keys = 0;

-- A changed value gets the types the parser infers for its new text, as with the formula.
SELECT 'types of changed values';
SELECT JSONAllPathsWithTypes(JSONRemove(j, '$.a[1]', '$.e[0]')), JSONAllPathsWithTypes(CAST(JSONRemove(j::String, '$.a[1]', '$.e[0]'), toTypeName(j)))
FROM (SELECT '{"a":[1,"x"],"e":[{"f":1},{"g":"s"}]}'::JSON AS j);
SELECT dynamicType(JSONRemove(j, '$.d[1]').d), dynamicType(CAST(JSONRemove(j::String, '$.d[1]'), toTypeName(j)).d)
FROM (SELECT '{"d":[1,"x"]}'::JSON(d Dynamic) AS j);
SELECT arrayMap(x -> dynamicType(x), r.s.:`Array(Dynamic)`), arrayMap(x -> dynamicType(x), f.s.:`Array(Dynamic)`)
FROM (SELECT JSONRemove(j, '$.s[3]') AS r, CAST(JSONRemove(j::String, '$.s[3]'), toTypeName(j)) AS f FROM (SELECT '{"s":[1,"x","2020-01-01","y"]}'::JSON(max_dynamic_paths = 0) AS j));
SELECT arrayMap(x -> dynamicType(x), r.s.:`Array(Dynamic)`), arrayMap(x -> dynamicType(x), f.s.:`Array(Dynamic)`)
FROM (SELECT JSONRemove(j, '$.s[3]') AS r, CAST(JSONRemove(j::String, '$.s[3]'), toTypeName(j)) AS f FROM (SELECT '{"s":[1,"x","2020-01-01","y"]}'::JSON AS j));
SELECT dynamicType(JSONRemove(j, '$.a[2]').a), dynamicType(CAST(JSONRemove(j::String, '$.a[2]'), toTypeName(j)).a)
FROM (SELECT x::JSON AS j FROM values('x String', '{"a":[1,"x","y"]}', '{"a":[1,2,"z"]}'));

SELECT 'a copy keeps the dynamic and shared data paths';
DROP TABLE IF EXISTS t_remove_layout;
DROP TABLE IF EXISTS t_remove_layout_copy;
CREATE TABLE t_remove_layout (j JSON(max_dynamic_paths = 2)) ENGINE = Memory;
CREATE TABLE t_remove_layout_copy (j JSON(max_dynamic_paths = 2)) ENGINE = Memory;
INSERT INTO t_remove_layout VALUES ('{"a":{"x":1},"d":2,"k1":3}');
INSERT INTO t_remove_layout_copy SELECT JSONRemove(j, '$.a') FROM t_remove_layout;
SELECT JSONDynamicPaths(j), JSONSharedDataPaths(j) FROM t_remove_layout_copy;

SELECT 'allowed differences';
-- Without escaping, a dot in a member name separates keys, also inside arrays and typed Map values.
SELECT JSONRemove(j, '$["a.x"]'), CAST(JSONRemove(j::String, '$.a.x'), toTypeName(j)), CAST(JSONRemove(j::String, '$["a.x"]'), toTypeName(j))
FROM (SELECT '{"a":{"x":1,"y":2}}'::JSON AS j);
SELECT JSONRemove(j, '$.arr[0]["a.b"]'), CAST(JSONRemove(j::String, '$.arr[0]["a.b"]'), toTypeName(j))
FROM (SELECT '{"arr":[{"a":{"b":1},"k":2}]}'::JSON AS j);
SELECT JSONRemove(j, '$.m["x.y"]'), CAST(JSONRemove(j::String, '$.m["x.y"]'), toTypeName(j))
FROM (SELECT '{"m":{"x.y":1,"z":2}}'::JSON(m Map(String, Int64)) AS j);
-- Which paths are dynamic paths and which are in shared data.
SELECT JSONDynamicPaths(JSONRemove(j, '$.a')), JSONSharedDataPaths(JSONRemove(j, '$.a')), countSubstrings(dumpColumnStructure(JSONRemove(j, '$.a')), 'Dynamic('),
    JSONDynamicPaths(CAST(JSONRemove(j::String, '$.a'), toTypeName(j))), JSONSharedDataPaths(CAST(JSONRemove(j::String, '$.a'), toTypeName(j)))
FROM t_remove_layout;
-- Values outside the removed paths keep their stored types.
SELECT JSONAllPathsWithTypes(JSONRemove(j, '$.d[0]')), JSONAllPathsWithTypes(CAST(JSONRemove(j::String, '$.d[0]'), toTypeName(j)))
FROM (SELECT '{"d":[1,2,3],"k1":5}'::JSON AS j)
SETTINGS output_format_json_quote_64bit_integers = 1;
-- The formula also reads back the text of values it does not change: 18446744073709551615 is a Float64 here, written as an integer.
SELECT toString(JSONRemove(j, '$.k')), toString(CAST(JSONRemove(j::String, '$.k'), toTypeName(j))),
    JSONAllPathsWithTypes(JSONRemove(j, '$.k')), JSONAllPathsWithTypes(CAST(JSONRemove(j::String, '$.k'), toTypeName(j)))
FROM (SELECT '{"f":[1.5,1e300,-0.0,18446744073709551615,0.1],"k":1}'::JSON AS j);
-- When the path changes that value, both read its new text.
SELECT '$.f[1]', toString(JSONRemove(j, '$.f[1]')) = toString(CAST(JSONRemove(j::String, '$.f[1]'), toTypeName(j)))
FROM (SELECT '{"f":[1.5,1e300,-0.0,18446744073709551615,0.1],"k":1}'::JSON AS j);
SELECT '$.f[3]', toString(JSONRemove(j, '$.f[3]')) = toString(CAST(JSONRemove(j::String, '$.f[3]'), toTypeName(j)))
FROM (SELECT '{"f":[1.5,1e300,-0.0,18446744073709551615,0.1],"k":1}'::JSON AS j);
-- A typed Float64 that the path does not change keeps its stored value; the document writes NaN as null and -0 as an integer.
SELECT isNaN(j.f), toString(JSONRemove(j, '$.k')), toString(CAST(JSONRemove(j::String, '$.k'), toTypeName(j)))
FROM (SELECT '{"f":"nan","k":1}'::JSON(f Float64) AS j);
SELECT toString(JSONRemove(j, '$.k')), toString(CAST(JSONRemove(j::String, '$.k'), toTypeName(j)))
FROM (SELECT '{"f":-0.0,"k":1}'::JSON(f Float64) AS j);
-- The types of a changed value are inferred after the earlier changed values, while the formula also reads the unchanged ones.
SELECT toString(JSONRemove(j, '$.a[2]')) = toString(CAST(JSONRemove(j::String, '$.a[2]'), toTypeName(j))),
    dynamicType(JSONRemove(j, '$.a[2]').a), dynamicType(CAST(JSONRemove(j::String, '$.a[2]'), toTypeName(j)).a)
FROM (SELECT x::JSON AS j FROM values('x String', '{"a":[1,"x"]}', '{"a":[1,2,3]}'));

SELECT 'Nullable, Dynamic, Variant and constant arguments';
SELECT JSONRemove(j, '$.a.b'), toTypeName(JSONRemove(j, '$.a.b')) FROM (SELECT CAST(x, 'Nullable(JSON)') AS j FROM values('x Nullable(String)', ('{"a":{"b":1,"c":2}}'), (NULL)));
SELECT JSONRemove('{"a":1,"b":[1,2]}'::JSON, '$.b[0]'), toTypeName(JSONRemove('{"a":1,"b":[1,2]}'::JSON, '$.b[0]'));
SELECT JSONRemove(d, '$.a') AS r, toTypeName(r), dynamicType(r) FROM (SELECT '{"a":1,"b":2}'::JSON::Dynamic AS d);
SELECT variantType(v), JSONRemove(v, '$.a') AS r, toTypeName(r), variantType(r)
FROM (SELECT 1 AS id, '{"a":1,"b":2}'::JSON::Variant(JSON, String) AS v UNION ALL SELECT 2, '{"a":1,"b":2}'::Variant(JSON, String))
ORDER BY id
SETTINGS cast_string_to_variant_use_inference = 0;
SELECT count() FROM (SELECT JSONRemove(j, '$.a') FROM t_remove WHERE id = 0);

SELECT 'INSERT SELECT and ALTER UPDATE';
DROP TABLE IF EXISTS t_remove_mt;
CREATE TABLE t_remove_mt (id UInt32, j JSON(max_dynamic_paths = 3, `a.b` UInt32, c Nullable(String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_remove_mt SELECT id, JSONRemove(j, '$.d[0]', '$.e[0].f') FROM t_remove;
SELECT id, j FROM t_remove_mt ORDER BY id;
ALTER TABLE t_remove_mt UPDATE j = JSONRemove(j, '$.a', '$.k6.m[0].o') WHERE 1 SETTINGS mutations_sync = 2;
SELECT id, j FROM t_remove_mt ORDER BY id;

-- The format settings are part of the identity of the function for the query condition cache.
-- startsWith captures no settings, unlike a comparison, so only JSONRemove tells the two predicates apart.
SELECT 'query condition cache';
DROP TABLE IF EXISTS t_remove_qcc;
CREATE TABLE t_remove_qcc (id UInt32, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_remove_qcc SELECT number, '{"d":[1,2,3],"k1":5}' FROM numbers(3);
SELECT count() FROM t_remove_qcc WHERE startsWith(JSONAllPathsWithTypes(JSONRemove(j, '$.d[0]'))['d'], 'Array(Nullable(String') SETTINGS use_query_condition_cache = 1;
SELECT count() FROM t_remove_qcc WHERE startsWith(JSONAllPathsWithTypes(JSONRemove(j, '$.d[0]'))['d'], 'Array(Nullable(String') SETTINGS use_query_condition_cache = 1, output_format_json_quote_64bit_integers = 1;

SELECT 'a rewritten value that does not fit its typed path';
SELECT JSONRemove(j, '$.t[0]'), CAST(JSONRemove(j::String, '$.t[0]'), toTypeName(j))
FROM (SELECT '{"t":[1,"a"]}'::JSON(t Tuple(Int64, String)) AS j)
SETTINGS type_json_skip_invalid_typed_paths = 1;

SELECT 'errors';
SELECT JSONRemove(j, materialize('$.a')) FROM t_remove; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT JSONRemove(j, '$') FROM t_remove; -- { serverError BAD_ARGUMENTS }
SELECT JSONRemove(j, '$[*]') FROM t_remove; -- { serverError BAD_ARGUMENTS }
SELECT JSONRemove(1, '$.a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT JSONRemove('{"t":[1,"a"]}'::JSON(t Tuple(Int64, String)), '$.t[0]'); -- { serverError INCORRECT_DATA }
SELECT CAST(JSONRemove('{"t":[1,"a"]}', '$.t[0]'), 'JSON(t Tuple(Int64, String))'); -- { serverError INCORRECT_DATA }

DROP TABLE t_remove;
DROP TABLE t_remove_typed;
DROP TABLE t_remove_typed_more;
DROP TABLE t_remove_variant;
DROP TABLE t_remove_escaped;
DROP TABLE t_remove_percent;
DROP TABLE t_remove_layout;
DROP TABLE t_remove_layout_copy;
DROP TABLE t_remove_mt;
DROP TABLE t_remove_qcc;
DROP TABLE t_remove_parser;
DROP TABLE t_remove_overlap;
