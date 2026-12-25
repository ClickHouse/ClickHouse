-- With `group_by_use_nulls`, a GROUP BY key that contains another key is found in an expression calculated after the aggregation
-- by the form that the key is resolved into there, with the inner key Nullable. For a higher-order function this form
-- includes the types of the arguments of its lambda, so it is made by the code that resolves the expression.
-- https://github.com/ClickHouse/ClickHouse/issues/133378

SET group_by_use_nulls = 1;

SELECT 'ROLLUP';
SELECT x, arrayExists(a -> a > 0, [x]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the same without a lambda';
SELECT x, has([x], 1) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'CUBE';
SELECT x, arrayExists(a -> a > 0, [x]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY CUBE(e, x) ORDER BY ALL;

SELECT 'GROUPING SETS';
SELECT x, arrayExists(a -> a > 0, [x]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY GROUPING SETS ((e, x), (e), ()) ORDER BY ALL;

SELECT 'lambda over two keys';
SELECT x, y, arrayCount(a -> a > 0, [x, y]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x, number % 3 AS y FROM numbers(6)) GROUP BY ROLLUP(e, x, y) ORDER BY ALL;

SELECT 'key that cannot be Nullable';
SELECT x, arrayMap(a -> a + 1, [x]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, [x + 1] AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'key written in every section';
SELECT x, arrayExists(a -> a > 0, [x]), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(arrayExists(a -> a > 0, [x]), x) HAVING arrayExists(a -> a > 0, [x]) IS NOT NULL ORDER BY arrayExists(a -> a > 0, [x]) DESC, x;

SELECT 'key is an alias defined in WHERE';
SELECT x, e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) WHERE (arrayExists(a -> a > 0, [x]) AS e) OR 1 GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'key in the body of the lambda';
SELECT x, arrayMap(a -> a + x, [10]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'lambda in a lambda';
SELECT x, arrayMap(a -> arrayExists(b -> b > a, [x]), [0]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'key in a key in a key';
SELECT x, (x + 1) * 2 AS m, toTypeName(m), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(x, x + 1, (x + 1) * 2) ORDER BY ALL;
SELECT x, (x + 1) * 2 AS m, toTypeName(m), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP((x + 1) * 2, x + 1, x) ORDER BY ALL;
SELECT x, arrayExists(a -> a > 0, [x]) AS e, e + 1 AS e1, toTypeName(e1), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e1, e, x) ORDER BY ALL;
SELECT x, arrayExists(a -> a > 0, [x]) + 1 AS e1, toTypeName(e1), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(arrayExists(a -> a > 0, [x]) + 1, arrayExists(a -> a > 0, [x]), x) ORDER BY ALL;

SELECT 'key inside an aggregate function';
SELECT x, arrayExists(a -> a > 0, [x]) AS e, sum(arrayExists(a -> a > 0, [x])), toTypeName(any(e)), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'subquery in the key, names of the columns';
SELECT x, arrayExists(a -> a > (SELECT 0), [x]), (SELECT 1), count() FROM (SELECT number % 2 AS x FROM numbers(4)) GROUP BY ROLLUP(arrayExists(a -> a > (SELECT 0), [x]), x) ORDER BY ALL FORMAT TSVWithNames;
