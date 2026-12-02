-- With `group_by_use_nulls`, an expression equal to a `GROUP BY` key is the key after the aggregation.
-- A function inside of the key can be a constant before the aggregation and not a constant after it
-- (`x IS NULL`, where `x` is another key that is not Nullable), or a constant with another value (`toTypeName(x)`).
-- The key was not found then, and the expression was calculated again from the Nullable key.
-- https://github.com/ClickHouse/ClickHouse/issues/133377

SET group_by_use_nulls = 1;

SELECT 'ROLLUP';
SELECT x, CASE WHEN x IS NULL THEN 'n/a' WHEN x = 1 THEN 'one' ELSE 'other' END AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'GROUPING SETS';
SELECT x, if(x IS NOT NULL AND x = 1, 'one', 'other') AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY GROUPING SETS ((e), (x)) ORDER BY ALL;

SELECT 'CUBE';
SELECT x, CASE WHEN x IS NULL THEN 'n/a' WHEN x = 1 THEN 'one' ELSE 'other' END AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY CUBE(e, x) ORDER BY ALL;

SELECT 'GROUP BY ALL';
SELECT x, CASE WHEN x IS NULL THEN 'n/a' WHEN x = 1 THEN 'one' ELSE 'other' END AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ALL WITH ROLLUP ORDER BY ALL;

SELECT 'a constant with another value after the aggregation';
SELECT x, concat(toTypeName(x), '-', toString(x % 2)) AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, isNullable(x) + x AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the constant is in a lambda';
SELECT x, arrayMap(a -> a + isNull(x), [x]) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the constant is calculated from the argument of a lambda';
SELECT number, arrayExists(a -> isNull(a), [number]) AS e, toTypeName(e), count() FROM numbers(2) GROUP BY ROLLUP(e, number) ORDER BY ALL;
SELECT number, arrayExists(a -> isNull(a), [number]) AS e, toTypeName(e), count() FROM numbers(2) GROUP BY CUBE(e, number) ORDER BY ALL;
SELECT number, arrayExists(a -> isNull(a), [number]) AS e, toTypeName(e), count() FROM numbers(2) GROUP BY GROUPING SETS ((e, number), (e), ()) ORDER BY ALL;
SELECT number, arrayExists(a -> isNull(a), [number]) AS e, toTypeName(e), count() FROM numbers(2) GROUP BY ALL WITH ROLLUP ORDER BY ALL;
SELECT number, arrayExists(a -> isNull(a), [number]) AS e, toTypeName(e), count() FROM numbers(2) GROUP BY ROLLUP(e, number) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
SELECT x, y, arrayFilter(a -> a IS NOT NULL, [x, y]) AS e, toTypeName(e), count() FROM (SELECT number % 2 AS x, number % 3 AS y FROM numbers(6)) GROUP BY ROLLUP(e, x, y) ORDER BY ALL;
SELECT x, arrayMap(a -> (a, toTypeName(a), toTypeName(x)), [x]) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, arrayMap((a, b) -> (isNull(a), isNull(b), a + b), [x], [x + 1]) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'lambda in a lambda';
SELECT x, arrayMap(a -> arrayMap(b -> (toTypeName(a), toTypeName(b), b), [a]), [x]) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'arguments of two lambdas with the same name';
SELECT x, arrayMap(a -> (arrayMap(a -> toTypeName(a), [toString(a)]), toTypeName(a)), [x]) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the key is a call of a lambda';
WITH (a -> a + isNull(a)) AS f SELECT x, f(x) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
WITH (v -> arrayMap(a -> (a, isNull(v), toTypeName(a)), [v])) AS f SELECT x, f(x) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the constant is next to a scalar subquery';
SELECT x, x + ((SELECT 1) + isNull(x)) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'the key is used in other expressions, in an aggregate function, in grouping and in HAVING';
SELECT x, toString(x) || if(isNull(x), 'null', 'not null') AS e, e || '!', count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, x + isNull(x) AS e, e + 1 AS e1, sum(x + isNull(x)), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, arrayMap(a -> (a, toTypeName(a)), [x]) AS e, max(arrayMap(a -> (a, toTypeName(a)), [x])), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, grouping(e), grouping(x), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) HAVING e IS NOT NULL ORDER BY ALL;

SELECT 'the key is written in every section';
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(if(x IS NULL, 'n/a', toString(x)), x) ORDER BY if(x IS NULL, 'n/a', toString(x)), x;

SELECT 'WITH TOTALS';
SELECT x, x + isNull(x) AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) WITH TOTALS ORDER BY ALL;

SELECT 'a distributed query';
SELECT x, x + isNull(x) AS e, count() FROM remote('127.0.0.{1,2}', view(SELECT number % 3 AS x FROM numbers(6))) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'a Nullable key inside: it was not a constant';
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, count() FROM (SELECT if(number % 3 = 0, NULL, number % 3) AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'constants that do not depend on a key';
SELECT x, x + (1 + 1) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, x + ((SELECT 1) + 1) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, x + (1 IN (SELECT 1)) AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;
SELECT x, CAST(x, 'UInt' || '16') AS e, toTypeName(e), count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL;

SELECT 'without the setting';
SELECT x, if(x IS NULL, 'n/a', toString(x)) AS e, count() FROM (SELECT number % 3 AS x FROM numbers(6)) GROUP BY ROLLUP(e, x) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
