-- `if` and `multiIf` with a constant condition are replaced by the chosen argument if another argument is invalid.
-- The exception from the invalid argument used to leave the expressions around it "in resolve process":
-- their aliases could not be referenced anymore, and after an aggregate function in the invalid argument
-- the rest of the query was analyzed as if it was inside an aggregate function.

SELECT '-- An alias of the function';
SELECT if(1, 1, nonexistent) AS c, c + 1;
SELECT if(0, nonexistent, 1) AS c, c + 1;
SELECT multiIf(1, 1, 1, 0, nonexistent) AS c, c + 1;
SELECT multiIf(0, nonexistent, 1, 2, 3) AS c, c + 1;
SELECT c + 1, if(1, 1, nonexistent) AS c;
SELECT if(hasColumnInTable('system', 'one', 'nonexistent'), nonexistent, 5) AS c, c + 1 FROM system.one;

SELECT '-- An alias of an expression with the function';
SELECT if(1, 1, nonexistent) + 0 AS c, c + 1, c + 2;
SELECT [if(1, 1, nonexistent), multiIf(1, 2, 1, 0, nonexistent)] AS a, a[1] + a[2] AS b, b * 2;
SELECT toString(if(1, number, nonexistent_function(number))) AS c, concat(c, '!') FROM numbers(2) ORDER BY c;
SELECT if(1, 1, c + nonexistent) AS c, c + 1;

SELECT '-- In the other parts of the query';
SELECT if(1, number, nonexistent) AS c FROM numbers(3) WHERE c > 0 ORDER BY c;
SELECT if(1, number, nonexistent) AS c FROM numbers(3) ORDER BY c DESC LIMIT 1;
SELECT multiIf(1, number % 2, 1, 0, nonexistent) AS c, count() FROM numbers(5) GROUP BY c ORDER BY c;
SELECT if(1, number % 2, nonexistent) AS c, count() AS n FROM numbers(5) GROUP BY c HAVING c = 1;
SELECT if(1, number, nonexistent) AS c, c + 1 AS d, d * 2 AS e FROM numbers(3) ORDER BY e DESC LIMIT 1 BY c > 0;

SELECT '-- With a scalar subquery, in a subquery, in a lambda';
SELECT if((SELECT 1), 1, nonexistent) AS c, c + 1;
SELECT c, d FROM (SELECT if(1, number, nonexistent) AS c, c * 10 AS d FROM numbers(2)) ORDER BY c;
SELECT if(1, 1, nonexistent) AS c, (SELECT c + 1);
SELECT arrayMap(x -> (if(1, x, nonexistent) AS y) + y, [1, 2]) AS a, a[2] + 1;

SELECT '-- An alias in the WITH clause';
WITH if(1, 1, nonexistent) AS c SELECT c + 41 AS x, toTypeName(x);
WITH if(1, 1, nonexistent) AS c, c + 1 AS d SELECT c, d, c + d AS e, e;

SELECT '-- An aggregate function in the invalid argument';
SELECT if(1, 0, sum(nonexistent)) AS c, number AS k, toTypeName(k) FROM numbers(2) GROUP BY number WITH ROLLUP ORDER BY k NULLS LAST SETTINGS group_by_use_nulls = 1;
SELECT if(1, 0, sum(nonexistent)), number AS k, toTypeName(k), count() FROM numbers(2) GROUP BY k WITH CUBE ORDER BY k NULLS LAST SETTINGS group_by_use_nulls = 1;

SELECT '-- The invalid argument is still an error when it is chosen';
SELECT if(0, 1, nonexistent) AS c, c + 1; -- { serverError UNKNOWN_IDENTIFIER }
SELECT multiIf(0, 1, 0, 2, nonexistent) AS c, c + 1; -- { serverError UNKNOWN_IDENTIFIER }
SELECT if(1, 1, nonexistent) AS c, d + 1; -- { serverError UNKNOWN_IDENTIFIER }
