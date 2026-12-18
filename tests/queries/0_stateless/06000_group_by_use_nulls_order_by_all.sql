-- With `group_by_use_nulls`, the projection is resolved after GROUP BY. It was resolved after all other sections of the query,
-- so `ORDER BY ALL` and `LIMIT BY ALL` were expanded from the expressions of the projection that were not resolved yet.

SET group_by_use_nulls = 1;

SELECT 'matcher';
SELECT * FROM (SELECT number AS a, number % 2 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
SELECT * APPLY toString FROM (SELECT number AS a, number % 2 AS b FROM numbers(3)) GROUP BY a, b WITH ROLLUP ORDER BY ALL;
SELECT COLUMNS('a|b'), count() FROM (SELECT number AS a, number % 2 AS b FROM numbers(3)) GROUP BY a, b WITH CUBE ORDER BY ALL DESC NULLS FIRST;

SELECT 'untuple';
SELECT untuple((number, number + 1)) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'column with the name all';
SELECT number AS all FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL; -- { serverError UNEXPECTED_EXPRESSION }
SELECT number AS all FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS enable_order_by_all = 0;

SELECT 'lambda with an aggregate function';
WITH (x -> sum(x)) AS f SELECT number % 2 AS k, f(number) FROM numbers(4) GROUP BY number WITH ROLLUP ORDER BY ALL LIMIT 1 BY ALL;
SELECT number % 2 AS k, sum(number) FROM numbers(4) GROUP BY number WITH ROLLUP ORDER BY ALL LIMIT 1 BY ALL;
WITH (x -> sum(x)) AS f SELECT number, f(number) FROM numbers(3) GROUP BY ALL WITH ROLLUP ORDER BY ALL;

SELECT 'names of the subqueries are the same as without the setting';
SELECT (SELECT 1), count() FROM numbers(3) GROUP BY number WITH ROLLUP HAVING count() > (SELECT 0) ORDER BY ALL FORMAT TSVWithNames;
SELECT (SELECT 1), count() FROM numbers(3) GROUP BY number WITH ROLLUP HAVING count() > (SELECT 0) ORDER BY ALL SETTINGS group_by_use_nulls = 0 FORMAT TSVWithNames;

SELECT 'other sections that use the projection';
SELECT number AS n, count() AS c FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY 2 DESC, 1 LIMIT 1 BY 2;
SELECT number + 1 AS a, count() AS c FROM numbers(3) GROUP BY number WITH ROLLUP HAVING a > 1 OR a IS NULL ORDER BY a DESC NULLS LAST;
SELECT number, sum(count()) OVER w AS s FROM numbers(3) GROUP BY number WITH ROLLUP WINDOW w AS (ORDER BY number) QUALIFY s > 1 ORDER BY ALL;
SELECT number AS n, count() AS c FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY n WITH FILL FROM 0 TO 5 INTERPOLATE (c AS c + 1);
