-- With `group_by_use_nulls`, a column transformer with an aggregate function uses the matched column as it is before the aggregation.
-- What a matcher matches is not always a column of a table: `COLUMNS(x)` can match an argument of a lambda, and `t.*`
-- can match the elements of a tuple that is an expression. Such an expression is resolved where the matcher is,
-- as it is after the aggregation, so the matcher is resolved again for the aggregate function.
-- The aggregate function was created for a Nullable argument, while the aggregation gave it a column that is not Nullable.

SET group_by_use_nulls = 1;

SELECT 'argument of a lambda';
WITH (x -> COLUMNS(x) APPLY sum) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY sum) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY sum) AS f SELECT f(number) FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY (y -> sum(y))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY (y -> argMax(y, x))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> (COLUMNS(x) APPLY sum, x, toTypeName(x))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY (y -> y + 1) APPLY (y -> y * 2) APPLY sum APPLY (y -> y + 100)) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> COLUMNS(x) APPLY toTypeName APPLY any) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arrayMap(y -> y, [COLUMNS(x) APPLY sum])) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'elements of a tuple that is an argument of a lambda';
WITH (x -> x.* APPLY sum) AS f SELECT f((number, number + 1)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> x.* APPLY (y -> y + 1) APPLY max) AS f SELECT f(tuple(number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'elements of a tuple that is an alias';
WITH tuple(number) AS a SELECT a.* APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH number AS n, tuple(n) AS a SELECT a.* APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number, number + 1) AS a SELECT a.* APPLY (x -> x * 2) APPLY sum, a.* FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number) AS a SELECT a.* APPLY (x -> (x, sum(x), toTypeName(x), any(toTypeName(x)))) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number) AS a SELECT a.* APPLY sum, a.* APPLY toTypeName, a.* APPLY toTypeName APPLY any FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number) AS a SELECT a.* APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP WITH TOTALS ORDER BY ALL;

SELECT 'matcher inside of an aggregate function';
WITH (x -> sum(COLUMNS(x) APPLY (y -> y + 1))) AS f SELECT f(number) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(number) AS a SELECT sum(a.* APPLY (y -> y + 1)), any(toTypeName(a.*)), sum(untuple(a)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'columns of a table';
SELECT COLUMNS(number) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT t.* APPLY sum FROM (SELECT number AS a, number + 1 AS b FROM numbers(3)) AS t GROUP BY a, b WITH ROLLUP ORDER BY ALL;
SELECT COLUMNS('a|b') APPLY sum FROM (SELECT number AS a, number + 1 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;

SELECT 'columns of a joined table';
SELECT t1.* APPLY sum FROM (SELECT number AS a FROM numbers(3)) AS t1 LEFT JOIN (SELECT number + 1 AS a FROM numbers(3)) AS t2 USING (a) GROUP BY a WITH ROLLUP ORDER BY ALL SETTINGS join_use_nulls = 1;
SELECT t2.* APPLY sum FROM (SELECT number AS a FROM numbers(3)) AS t1 LEFT JOIN (SELECT number + 1 AS a, number AS c FROM numbers(3)) AS t2 USING (a) GROUP BY a, c WITH ROLLUP ORDER BY ALL SETTINGS join_use_nulls = 1;

SELECT 'a transformer that discards the matched expression before an aggregate one';
WITH tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* REPLACE (number AS `1`) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* REPLACE (number AS `1`) APPLY sum FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* REPLACE (number AS `1`) APPLY sum FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY (x -> number) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT * REPLACE (number + 1 AS number) APPLY (x -> argMax(x, number)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (y -> x) AS h SELECT * APPLY (x -> h(1)) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> number) AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> number) AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH (x -> number) AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH (x -> x * 2) AS h, tuple(number) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> number) AS h0, h0 AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> number) AS h0, h0 AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH (x -> number) AS h0, h0 AS h, tuple(toUInt64(if(isNullable(number), '1', 'invalid'))) AS t SELECT t.* APPLY h APPLY sum FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;

SELECT 'an APPLY lambda that uses its argument through an alias of an expression';
WITH x + 1 AS z SELECT * APPLY (x -> z) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH x + 1 AS z SELECT * APPLY (x -> z) APPLY sum FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;
WITH x + 1 AS z SELECT * APPLY (x -> z) APPLY sum FROM numbers(3) GROUP BY GROUPING SETS ((number), ()) ORDER BY ALL SETTINGS enable_identifier_resolve_cache = 0;
WITH x + 1 AS z0, z0 AS z SELECT * APPLY (x -> z) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
