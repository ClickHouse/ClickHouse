-- With `group_by_use_nulls`, if an argument of a lambda as it is written is `untuple(tuple(e_1, ..., e_n))`, only the element
-- that the body uses before the aggregation is resolved again, as it is before the aggregation. An alias of a single
-- expression is such an element too. A named `APPLY` lambda keeps the aliases of the other elements when the element uses them.

SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

SELECT 'an alias of a single expression as an element';
WITH number AS n, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((n, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH n AS m, number AS n, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((m, toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH number AS n, ((x, y) -> sum(x) + y) AS f
SELECT f(* REPLACE (untuple((n, toUInt64(if(isNullable(number), '1', 'invalid')))) AS number)) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((number + 1 AS a, toUInt64(if(isNullable(a), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'an alias of another element in a named APPLY lambda';
WITH 1000 AS a, ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + 10)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + 10)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'an alias of another element that the element does not use in a named APPLY lambda';
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(* APPLY (n -> untuple((n, toUInt64(if(isNullable(n), '1', 'invalid')) AS a)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(* APPLY (n -> untuple((n, toUInt64(if(isNullable(n) AS b, '1', 'invalid')))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH ((x, y, z) -> sum(x) + y) AS f
SELECT f(* APPLY (n -> untuple((n, toUInt64(if(isNullable(n), '1', 'invalid')), n + 1 AS c)), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(* APPLY (n -> untuple((n, toUInt64(if(isNullable(n), '1', 'invalid')) AS a)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'only the aliases of other elements that the element uses are kept in a named APPLY lambda';
WITH ((x, y, z) -> sum(y) + z) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + 10, toUInt64(if(isNullable(n), '1', 'invalid')))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y, z) -> sum(y) + z) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + 10, toUInt64(if(isNullable(n), '1', 'invalid')))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH ((x, y, z, w) -> sum(z) + w) AS f
SELECT f(* APPLY (n -> untuple((n AS b, b + 1 AS a, a + 10, toUInt64(if(isNullable(n), '1', 'invalid')))), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;

SELECT 'an alias of another element used in a nested scope or through a matcher in a named APPLY lambda';
WITH 1000 AS a, ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + (SELECT 10 AS a))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + (SELECT 10 AS a))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 1000 AS a, ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((n + 1 AS a, a + arraySum(arrayMap(z -> (z AS a), [10])))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(1000) AS a, ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((tuple(n + 1) AS a, plus(a.*, 10))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(1000) AS a, ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((tuple(n + 1) AS a, plus(a.*, 10))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a name of a function or a name hidden in a nested scope is not a reference to an alias of another element';
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS plus, n + 1)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS plus, n + 1)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS a, arrayMap(a -> a + 1, [n])[1])), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS a, n + (SELECT 1 AS a, a + 1).2)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'an alias of a lambda in another element of a named APPLY lambda';
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> z + n) AS g, [n]), g(10))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> z + n) AS g, [n]), arrayMap(g, [10])[1])), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> z + n) AS g, [toUInt64(if(isNullable(n), '1', 'invalid'))]), g(10))), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;

SELECT 'a call of a lambda as an element of untuple';
WITH (x -> x) AS identity2, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((identity2(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x) AS identity2, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((identity2(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH (x -> untuple((x, x))) AS twice, ((x, y, z) -> sum(x) + y) AS f
SELECT f(untuple((twice(number), toUInt64(if(isNullable(number), '1', '2'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'an alias defined inside of a nested lambda in a named APPLY lambda';
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS a, arrayMap(z -> ((z AS a) + a), [n])[1])), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((toUInt64(if(isNullable(n), '1', 'invalid')) AS a, arrayMap(z -> ((z AS a) + a), [n])[1])), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'an alias of an alias of a lambda in a named APPLY lambda';
WITH (z -> z + 1000) AS h, ((x, y, z) -> sum(z)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> z + n) AS g, [n]), arrayMap(g AS h, [n]), h(10))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y, z) -> sum(z)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> z + n) AS g, [n]), arrayMap(g AS h, [n]), h(10))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;

SELECT 'a lambda with an array argument in another element of a named APPLY lambda';
WITH ((x, y) -> sum(y)) AS f
SELECT f(* APPLY (n -> untuple((arrayMap((z -> arrayMap(w -> w + n, z)[1]) AS g, [[n]]), g([10]))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a call of an alias of a lambda as an element of untuple';
WITH (x -> x) AS identity2, identity2 AS identity3, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((identity3(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x) AS identity2, identity2 AS identity3, ((x, y) -> sum(x) + y) AS f
SELECT f(untuple((identity3(number), toUInt64(if(isNullable(number), '1', 'invalid'))))) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a list-form COLUMNS of lambda arguments';
WITH ((a, b) -> sum(a) + b) AS f, ((x, y) -> f(COLUMNS(x, y))) AS g
SELECT g(number, if(isNullable(number), number, toUInt64('invalid'))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((a, b) -> sum(a) + b) AS f, ((x, y) -> f(COLUMNS(x, y))) AS g
SELECT g(number, if(isNullable(number), number, toUInt64('invalid'))) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a lambda alias named tuple inside of a named APPLY lambda';
WITH ((x, y) -> sum(x)) AS f
SELECT f(* APPLY (n -> untuple(tuple(n, arrayMap(((a, b) -> arrayZip([a + 10], [b + 20])[1]) AS tuple, [n], [n])[1].1)), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x)) AS f
SELECT f(* APPLY (n -> untuple(tuple(n, arrayMap(((a, b) -> arrayZip([a + 10], [b + 20])[1]) AS tuple, [n], [n])[1].1)), 'p_')) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a qualified matcher of an alias of a tuple';
WITH ((x, y) -> sum(x) + y) AS f, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS t
SELECT f(t.*) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS t
SELECT f(t.*) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS t
SELECT f(t.*) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH ((x, y) -> sum(x) + y) AS f, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS t, t AS u
SELECT f(u.* REPLACE (number * 10 AS `2`)) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS t
SELECT f(t.* APPLY (x -> x + 1)) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a qualified matcher of an alias of a tuple inside of a lambda with an argument of the same name as an identifier in the tuple';
WITH 10 AS v, tuple(v) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number + 10) AS t, (number -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number + 1000) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a qualified matcher of an alias of a tuple inside of a lambda whose argument has the name of an identifier in an unused element';
WITH 10 AS v, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid')) + v) AS t, (v -> f(t.*)) AS g, ((x, y) -> sum(x) + y) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 10 AS v, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid')) + v) AS t, (v -> f(t.*)) AS g, ((x, y) -> sum(x) + y) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH 10 AS v, tuple(number, toUInt64(if(isNullable(number), '1', 'invalid')) + v) AS t, (v -> f(t.*)) AS g, ((x, y) -> sum(x) + y) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a qualified matcher of an alias of a tuple whose element calls a lambda with a free name bound by the lambda around the matcher';
WITH 10 AS v, (x -> v) AS h, tuple(h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH 10 AS v, (x -> v) AS h0, h0 AS h, (y -> h(y)) AS k, tuple(k(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a qualified matcher of an alias of a tuple whose element has a nested lambda with an argument of the name bound around the matcher';
WITH 10 AS v, tuple(arrayMap(v -> v + 1, [number])[1], toUInt64(if(isNullable(number), '1', 'invalid'))) AS t, (v -> f(t.*)) AS g, ((x, y) -> sum(x) + y) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'a qualified matcher of an alias of a tuple whose element passes a lambda that uses a name bound around the matcher to a higher-order function';
WITH 10 AS v, (x -> v) AS h, tuple(arrayMap(h, [number])[1]) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(arrayMap(h, [number])[1]) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(arrayMap(h, [number])[1]) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'a qualified matcher of an alias of a tuple whose element calls a SQL user defined function that calls a lambda with a free name bound around the matcher';
DROP FUNCTION IF EXISTS function_06134_h;
CREATE FUNCTION function_06134_h AS x -> h(x);
WITH 10 AS v, (x -> v) AS h, tuple(function_06134_h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(function_06134_h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH 10 AS v, (x -> v) AS h, tuple(function_06134_h(number)) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH 10 AS v, (x -> v) AS h, tuple(arrayMap(function_06134_h, [number])[1]) AS t, (v -> f(t.*)) AS g, (x -> sum(x)) AS f
SELECT g(number) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
DROP FUNCTION function_06134_h;

SELECT 'a qualified matcher of an alias of a tuple whose element passes an argument of an enclosing lambda that is a lambda using a name bound around the matcher to a higher-order function';
WITH 10 AS v, (x -> sum(x)) AS f, (v -> f(t.*)) AS inner_f, (h -> tuple(tuple(arrayMap(h, [number])[1]) AS t, inner_f(number)).2) AS g
SELECT g(x -> v) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH 10 AS v, (x -> sum(x)) AS f, (v -> f(t.*)) AS inner_f, (h -> tuple(tuple(arrayMap(h, [number])[1]) AS t, inner_f(number)).2) AS g
SELECT g(x -> v) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH 10 AS v, (x -> sum(x)) AS f, (v -> f(t.*)) AS inner_f, (h -> tuple(tuple(arrayMap(h, [number])[1]) AS t, inner_f(number)).2) AS g
SELECT g(x -> v) AS r
FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH 10 AS v, (x -> sum(x)) AS f, (v -> f(t.*)) AS inner_f, (h -> tuple(tuple(h(number)) AS t, inner_f(number)).2) AS g
SELECT g(x -> v) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
