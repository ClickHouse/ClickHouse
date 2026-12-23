-- The `grouping` function accepts an expression that is equal to a `GROUP BY` key.
-- An alias does not matter for that, as it does not matter for any other expression equal to a key.
-- The argument was compared with the keys together with the aliases, so it was not found
-- if the key had an alias and the argument did not have it, or the other way around.
-- https://github.com/ClickHouse/ClickHouse/issues/136518

SELECT 'the key is an alias, the argument is the expression';
SELECT grouping(number + 1) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY k ORDER BY ALL;
SELECT grouping(number + 1) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(k) ORDER BY ALL;
SELECT grouping(number + 1) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY CUBE(k) ORDER BY ALL;
SELECT grouping(number + 1) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY GROUPING SETS ((k), ()) ORDER BY ALL;

SELECT 'the key is the expression, the argument is an alias';
SELECT grouping(k) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY number + 1 ORDER BY ALL;
SELECT grouping(k) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(number + 1) ORDER BY ALL;

SELECT 'the alias is defined in GROUP BY';
SELECT grouping(number + 1) AS g, count() FROM numbers(2) GROUP BY number + 1 AS k ORDER BY ALL;
SELECT grouping(number + 1) AS g, k, count() FROM numbers(2) GROUP BY ROLLUP(number + 1 AS k) ORDER BY ALL;

SELECT 'two aliases of the same expression';
SELECT grouping(a) AS g, number + 1 AS a, number + 1 AS b, count() FROM numbers(2) GROUP BY b ORDER BY ALL;

SELECT 'several keys';
SELECT grouping(number % 2, number % 3) AS g, number % 2 AS a, number % 3 AS b, count() FROM numbers(6) GROUP BY ROLLUP(a, b) ORDER BY ALL;
SELECT grouping(b, a) AS g, number % 2 AS a, number % 3 AS b, count() FROM numbers(6) GROUP BY CUBE(number % 2, number % 3) ORDER BY ALL;

SELECT 'with group_by_use_nulls';
SELECT grouping(number + 1) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(k) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT grouping(k) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(number + 1) ORDER BY ALL SETTINGS group_by_use_nulls = 1;

SELECT 'in HAVING and ORDER BY';
SELECT number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(k) HAVING grouping(number + 1) = 0 ORDER BY ALL;
SELECT number + 1 AS k, count() FROM numbers(2) GROUP BY ROLLUP(k) ORDER BY grouping(number + 1), k;

SELECT 'an expression that is not a key is still rejected';
SELECT grouping(number + 2) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY k; -- { serverError BAD_ARGUMENTS }
SELECT grouping(number) AS g, number + 1 AS k, count() FROM numbers(2) GROUP BY k; -- { serverError BAD_ARGUMENTS }

SELECT 'columns of different tables with the same name are different keys';
SELECT grouping(t2.x) FROM (SELECT 1 AS x) AS t1 JOIN (SELECT 1 AS x) AS t2 ON t1.x = t2.x GROUP BY t1.x; -- { serverError BAD_ARGUMENTS }
SELECT grouping(t1.x) FROM (SELECT 1 AS x) AS t1 JOIN (SELECT 1 AS x) AS t2 ON t1.x = t2.x GROUP BY t1.x;
