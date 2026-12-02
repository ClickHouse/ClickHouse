-- With `group_by_use_nulls`, an alias is another expression before the aggregation (inside of an aggregate function),
-- where the GROUP BY keys are not Nullable, than after it. The result of resolving an identifier was cached
-- in one of the two places and reused in the other one when the expression did not contain a key itself,
-- such as a constant calculated from the type of a key.

SET group_by_use_nulls = 1;

SELECT 'constant from the type of a key';
SELECT toTypeName(number) AS t, any(t) AS a, t AS t2 FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT any(t) AS a, toTypeName(number) AS t, t AS t2 FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT toTypeName(number) AS t, t AS t2, any(t) AS a, t AS t3 FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH toTypeName(number) AS t SELECT any(t), t FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH toTypeName(number) AS t SELECT t, any(t) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH toTypeName(number) AS t SELECT t, any(t), t, any(t) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH toTypeName(number) AS t SELECT any(t), t FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;

SELECT 'check of the key for NULL';
SELECT number IS NULL AS n, sum(n) AS s, n AS n2 FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH number IS NULL AS n SELECT sum(n), n FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH number IS NULL AS n SELECT n, sum(n) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH isNullable(number) AS n SELECT n, max(n), n FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'alias of an alias';
WITH toTypeName(number) AS t, concat(t, '!') AS u SELECT any(u), u, any(u), u FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'alias inside of a lambda';
SELECT arrayMap(z -> (number + 1 AS y, toTypeName(y), any(toTypeName(y)), toTypeName(y)), [1]) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT arrayMap(z -> (any(toTypeName(number + 1 AS y)), toTypeName(y)), [1]) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT arrayMap(z -> (toTypeName(number) AS t, any(t), t), [1]) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (x + 1 AS y, sum(y), toTypeName(y), any(toTypeName(y)))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (toTypeName(x) AS t, any(t), t, any(t))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'arguments of grouping';
WITH number + 1 AS k SELECT k, grouping(k), toTypeName(k) FROM numbers(3) GROUP BY k WITH ROLLUP ORDER BY ALL;

SELECT 'without the setting';
WITH toTypeName(number) AS t SELECT any(t), t FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 0;
