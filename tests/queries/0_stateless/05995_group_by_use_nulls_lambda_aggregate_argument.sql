-- An argument of a lambda is resolved where the lambda is called, and under `group_by_use_nulls` a GROUP BY key is Nullable there.
-- Inside an aggregate function of the lambda body it has to be the key before the aggregation, which is not Nullable:
-- the aggregate function was resolved for a Nullable argument and read a column that is not Nullable.

SET group_by_use_nulls = 1;

SELECT 'rollup';
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT 'cube';
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
SELECT 'grouping sets';
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;
SELECT 'group by all';
WITH (x -> sum(x)) AS f SELECT number, f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY ALL WITH ROLLUP ORDER BY ALL;

SELECT 'inside and outside of the aggregate function';
WITH (x -> (x, sum(x))) AS f SELECT f(number) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x + sum(x)) AS f SELECT f(number) AS r, toTypeName(r) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'expression with the key';
WITH (x -> sum(x)) AS f SELECT f(number + 1) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT 'expression that is the key';
WITH (x -> sum(x)) AS f SELECT f(number + 1) AS s, toTypeName(s) FROM numbers(3) GROUP BY number + 1 WITH ROLLUP ORDER BY ALL;
SELECT 'key inside of a key';
WITH (x -> sum(x)) AS f SELECT f(number + 1) AS s, toTypeName(s) FROM numbers(3) GROUP BY number, number + 1 WITH ROLLUP ORDER BY ALL;

SELECT 'nested lambdas';
WITH (x -> sum(x)) AS f, (y -> f(y) + 1) AS g SELECT g(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'other aggregate functions';
WITH (x -> sumIf(x, x > 0)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (count(x), arraySort(groupArray(x)), argMax(x, x))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(if(x > 0, x, 0))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'grouping';
WITH (x -> grouping(x)) AS f SELECT number, f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> grouping(x)) AS f SELECT f(number + 1) FROM numbers(3) GROUP BY number + 1 WITH ROLLUP ORDER BY ALL;

SELECT 'window functions';
WITH (x -> sum(x) OVER ()) AS f SELECT number, f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(sum(x)) OVER ()) AS f SELECT number, f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'higher-order functions';
WITH (x -> sum(arraySum(arrayMap(y -> y + x, [1, 2])))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arraySort(groupArray(arrayMap(y -> y + 1, x)))) AS f SELECT f([number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arraySort(groupArray(x))) AS f SELECT f(arrayMap(y -> y + 1, [number])) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arraySort(groupArray(arrayMap(y -> arrayMap(z -> z + y, [1, 2]), x)))) AS f SELECT f([number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arraySort(groupArray(arrayMap((y, z) -> y + z + x[1], x, [10])))) AS f SELECT f([number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(arrayFold((acc, y) -> acc + y, x, toUInt64(0)))) AS f SELECT f([number, number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(length(arrayFilter(y -> y > 0, x)))) AS f SELECT f([number, number]) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'type of the argument';
WITH (x -> (toTypeName(x), any(toTypeName(x)))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'lambda as an argument of a lambda';
WITH (x -> sum(x)) AS f, ((g, x) -> g(x)) AS h SELECT h(f, number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'lambda with the name of an aggregate function';
WITH (x -> x + 1) AS sum SELECT sum(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x, avg(x))) AS sum SELECT sum(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x) AS sum SELECT * APPLY abs APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x) AS sum, (y -> sum(y + 1)) AS g SELECT g(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x) AS sum, (y -> (sum(y), max(y))) AS g SELECT g(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'having and order by';
WITH (x -> sum(x)) AS f SELECT number FROM numbers(3) GROUP BY number WITH ROLLUP HAVING f(number) >= 1 ORDER BY f(number) DESC, number;

SELECT 'matchers';
WITH (x -> sum(x)) AS f SELECT * APPLY f FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT * APPLY (y -> f(y)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(*) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(COLUMNS('number')) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY abs APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT * APPLY (x -> x + 1) APPLY f FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> arrayMap(y -> y + 1, [x])) APPLY groupArray APPLY arraySort FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> x + 1) APPLY (x -> abs(x) * 10 + intDiv(x, 1)) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'tuple';
WITH (x -> sum(x.1)) AS f SELECT f((number, 1)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> argMax(x.*)) AS f SELECT f((number, number)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> any(toTypeName(x.*))) AS f SELECT f(tuple(number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'other kinds of keys';
WITH (x -> max(x)) AS f SELECT f(s) AS m, toTypeName(m) FROM (SELECT toString(number) AS s FROM numbers(3)) GROUP BY s WITH ROLLUP ORDER BY ALL;
WITH (x -> max(x)) AS f SELECT f(s) AS m, toTypeName(m) FROM (SELECT toLowCardinality(toString(number)) AS s FROM numbers(3)) GROUP BY s WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(x) AS s, toTypeName(s) FROM (SELECT number FROM numbers(3)) ARRAY JOIN [number] AS x GROUP BY x WITH ROLLUP ORDER BY ALL;

SELECT 'distributed';
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'alias columns';
CREATE TABLE t_alias (a UInt64, b ALIAS a + 1, c Nullable(UInt64) ALIAS a) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias VALUES (1), (2);
WITH (x -> sum(x)) AS f SELECT f(b) AS s, toTypeName(s) FROM t_alias GROUP BY a WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(b) AS s, toTypeName(s) FROM t_alias GROUP BY b WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(c) AS s, toTypeName(s) FROM t_alias GROUP BY a WITH ROLLUP ORDER BY ALL;
DROP TABLE t_alias;

SELECT 'a Nullable column that only looks like the key';
CREATE TABLE t_join (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_join VALUES (1), (2);
SELECT l.k, sum(r.k) AS s, toTypeName(s) FROM t_join AS l LEFT JOIN t_join AS r ON l.k = r.k + 1 GROUP BY l.k WITH ROLLUP ORDER BY ALL SETTINGS join_use_nulls = 1;
WITH (x -> sum(x)) AS f SELECT l.k, f(l.k) AS s, toTypeName(s) FROM t_join AS l LEFT JOIN t_join AS r ON l.k = r.k + 1 GROUP BY l.k WITH ROLLUP ORDER BY ALL SETTINGS join_use_nulls = 1;
DROP TABLE t_join;

SELECT 'an argument of a lambda that only looks like the key';
WITH (x -> sum(arraySum(arrayMap(number -> ifNull(number, 0) + x, [toNullable(toUInt64(10))])))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> arrayMap(number -> ifNull(number, 0), [toNullable(x + 10)])) APPLY groupArray APPLY arraySort FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'subquery';
WITH (x -> sum(x)) AS f SELECT f(number IN (SELECT 1)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x IN (SELECT 1))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(arrayExists(y -> y IN (SELECT 1), [number])) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * APPLY (x -> x IN (SELECT 1)) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'totals';
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP WITH TOTALS ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH CUBE WITH TOTALS ORDER BY ALL;
WITH (x -> (x, sum(x))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP WITH TOTALS ORDER BY ALL;
WITH (x -> sum(x)) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH TOTALS ORDER BY ALL;
