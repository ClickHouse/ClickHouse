-- With `group_by_use_nulls`, a GROUP BY key is Nullable after the aggregation and keeps its type before it.
-- An argument of a lambda that is used inside an aggregate function of the lambda is resolved as it is before the aggregation,
-- from the expression as it is written in the query, so the result is the same as if the body of the lambda was written in place.

SET group_by_use_nulls = 1;

SELECT 'constant calculated from the type of the argument';
WITH (x -> any(x)) AS f SELECT f(toTypeName(number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT any(toTypeName(number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x, any(x))) AS f SELECT f(toTypeName(number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT (toTypeName(number), any(toTypeName(number))) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x, sum(x))) AS f SELECT f(isNull(number)) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY toTypeName APPLY (x -> (x, any(x))) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> toTypeName(x)) APPLY any FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'constant key';
WITH (x -> sum(x)) AS f SELECT f(1) AS s, toTypeName(s) FROM numbers(3) GROUP BY 1 WITH ROLLUP ORDER BY ALL SETTINGS enable_positional_arguments = 0;
WITH (x -> (x, max(x))) AS f SELECT f('a') AS r, toTypeName(r) FROM numbers(3) GROUP BY 'a' WITH ROLLUP ORDER BY ALL;

SELECT 'the same call in several places of the query';
WITH (x -> sum(x)) AS f SELECT number, f(number) AS s FROM numbers(3) GROUP BY 1 WITH ROLLUP ORDER BY 2, 1;
WITH (x -> x + 1) AS f SELECT f(number) AS k, sum(number), toTypeName(k) FROM numbers(3) GROUP BY 1 WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(number) AS s FROM numbers(3) GROUP BY number WITH ROLLUP HAVING f(number) > 0 ORDER BY f(number), number LIMIT 1 BY f(number);
WITH (x -> (x, sum(x))) AS f SELECT f(number) AS r, r.1, r.2, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'argument with a subquery';
WITH (x -> sum(x)) AS f SELECT f(number + (SELECT 1)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x, sum(x))) AS f SELECT f(number + (SELECT max(number) FROM numbers(3))) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(number IN (SELECT number FROM numbers(2))) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'argument with an alias';
WITH (x -> sum(x)) AS f SELECT f(number + 1 AS a) AS s, a, toTypeName(a) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT number + 1 AS a, f(a) AS s, f(a + 1) AS s2, toTypeName(a) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'several arguments';
WITH ((x, y) -> sum(x)) AS f SELECT f(number, number + 1) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> (y, sum(x * y), toTypeName(y), any(toTypeName(y)))) AS f SELECT f(number, number + 1) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x + y)) AS f SELECT f(*, 10) AS s FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> (sum(x), max(y))) AS f SELECT f(*) AS r, toTypeName(r) FROM (SELECT number AS a, number + 1 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
WITH ((x, y, z) -> (x, sum(y), max(z))) AS f SELECT f(number, untuple((number, number + 1))) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'an argument that is valid only after the aggregation and is used only there';
WITH ((x, y) -> sum(x) + y) AS f SELECT f(number, toUInt64(if(isNullable(number), '1', 'invalid'))) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((y, x) -> sum(x) + y) AS f SELECT f(toUInt64(if(isNullable(number), '1', 'invalid')), number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x + y)) AS f SELECT f(number, toUInt64(if(isNullable(number), '1', 'invalid'))) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL; -- { serverError CANNOT_PARSE_TEXT }

SELECT 'elements of a named tuple';
WITH (x -> (sum(x.a), max(x.b))) AS f SELECT f(t) AS r, toTypeName(r) FROM (SELECT CAST((number, toString(number)), 'Tuple(a UInt64, b String)') AS t FROM numbers(3)) GROUP BY t WITH ROLLUP ORDER BY ALL;

SELECT 'other ways to refer to an argument';
WITH (x -> (x.*, argMax(x.*))) AS f SELECT f((number, number + 1)) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(COLUMNS(x))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (toTypeName(x), any(toTypeName(x)), toTypeName(x), any(toTypeName(x)))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (any(toTypeName(x)), toTypeName(x), any(toTypeName(x)), toTypeName(x))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (arrayMap(y -> toTypeName(x), [1]), any(arrayMap(y -> toTypeName(x), [1])))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'several levels of lambdas';
WITH (x -> sum(x)) AS f, (y -> f(y + 1)) AS g, (z -> g(z * 2)) AS h SELECT h(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x, sum(x))) AS f, (y -> f(y + 1)) AS g SELECT g(number) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (toTypeName(x), any(toTypeName(x)))) AS f, (y -> f(y)) AS g, (z -> g(z)) AS h SELECT h(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((g, x) -> sum(g(x))) AS h SELECT h(y -> y + 1, number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((g, x) -> (g(x), any(g(x)))) AS h SELECT h(y -> toTypeName(y), number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'lambda inside of an aggregate function';
WITH (x -> x + 1) AS f SELECT sum(f(number)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> toTypeName(x)) AS f SELECT any(f(number)), f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'subquery in the body';
WITH (x -> (SELECT sum(x))) AS f SELECT number, f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY number SETTINGS allow_experimental_correlated_subqueries = 1;

SELECT 'ALIAS column that is used in the body, its expression is calculated before the aggregation';
CREATE TABLE t_alias (a UInt64, b ALIAS a + 1, c Nullable(UInt64) ALIAS a) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias VALUES (1), (2);
WITH (x -> sum(b + x)) AS f SELECT f(1) AS s, toTypeName(s) FROM t_alias GROUP BY a WITH ROLLUP ORDER BY ALL;
WITH (x -> (sum(x), max(c))) AS f SELECT f(b) AS r, toTypeName(r) FROM t_alias GROUP BY a WITH ROLLUP ORDER BY ALL;
SELECT sum(arraySum(arrayMap(y -> y + b, [1]))) AS s, toTypeName(s) FROM t_alias GROUP BY a WITH ROLLUP ORDER BY ALL;
DROP TABLE t_alias;

SELECT 'column transformers';
SELECT * REPLACE (number + 1 AS number) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> x + 1) APPLY (x -> (x, sum(x), toTypeName(x), any(toTypeName(x)))) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> x + 1) APPLY (x -> x * 2) APPLY (x -> sum(x)) APPLY (x -> x + 100) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * EXCEPT (b) APPLY sum, toTypeName(a) FROM (SELECT number AS a, number AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;

SELECT 'names of the columns';
WITH (x -> sum(x)) AS f SELECT f(number + 1), f(number) AS q, number, f((SELECT 1)), (SELECT 2) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL FORMAT TSVWithNamesAndTypes;
SELECT * APPLY (x -> x + 1) APPLY sum, * APPLY (x -> x + (SELECT 1)) APPLY (x -> sum(x)), (SELECT 2) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL FORMAT TSVWithNamesAndTypes;

SELECT 'nested calls of the same lambda';
WITH ((h, x) -> h(x)) AS f SELECT f(x -> sum(x), f(x -> x, number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((h, x) -> h(x)) AS f SELECT f(x -> sum(x), f(x -> x, number)) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH ((h, x) -> h(x)) AS f SELECT f(x -> sum(x), f(x -> x, number)) FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH (x -> sum(g(x))) AS f, (x -> f(x)) AS g SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP; -- { serverError UNSUPPORTED_METHOD }
