-- With `group_by_use_nulls`, an argument of a lambda that the body uses before the aggregation is resolved again, as it is
-- before the aggregation. If one argument as it is written is resolved into several arguments of the lambda by `untuple`,
-- only the element that is used before the aggregation is resolved again, unless the elements do not correspond to the
-- arguments one to one.

SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

SELECT 'one matched column resolved into several arguments';
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(* REPLACE (untuple((number, toUInt64(if(isNullable(number), '1', 'invalid')))) AS number)) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> sum(x) + y) AS f
SELECT f(* APPLY (n -> untuple((n, toUInt64(if(isNullable(n), '1', 'invalid')))), 'p_')) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH ((x, y) -> y + sum(x)) AS f
SELECT f(* REPLACE STRICT (untuple((number, toUInt64(if(isNullable(number), '1', 'invalid')))) AS number)) AS r
FROM numbers(3) GROUP BY number WITH CUBE ORDER BY ALL;

SELECT 'elements resolved into other numbers of nodes';
WITH ((a, b) -> sum(b)) AS f
SELECT f(untuple(tuple(untuple(tuple(number, number + 1)), untuple(tuple())))) AS r
FROM numbers(3) GROUP BY ROLLUP(number) ORDER BY ALL;
WITH untuple((number, number + 1)) AS u, untuple(tuple()) AS v, ((a, b) -> sum(b)) AS f
SELECT f(untuple(tuple(u, v))) AS r
FROM numbers(3) GROUP BY ROLLUP(number) ORDER BY ALL;

SELECT 'lambdas with the names of untuple and tuple';
WITH (t -> t.* APPLY (a -> a + 1)) AS untuple, (x -> sum(x)) AS f
SELECT f(untuple(tuple(number))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> arrayZip([x + 1])[1]) AS tuple, (x -> sum(x)) AS f
SELECT f(untuple(tuple(number))) AS r
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
