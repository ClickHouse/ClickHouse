-- An executable user defined function is resolved again when the type of a GROUP BY key inside its arguments changes:
-- to Nullable under `group_by_use_nulls`, and back to the original type inside an aggregate function.
-- `test_function` is configured in `tests/config/test_function.xml`, it sums two arguments of type UInt64.

SET group_by_use_nulls = 1;

SELECT 'key inside of a key';
SELECT test_function(number, number) AS k, number, toTypeName(k) FROM numbers(3) GROUP BY k, number WITH ROLLUP ORDER BY ALL;

SELECT 'argument of a lambda';
WITH (x -> sum(x)) AS f SELECT f(test_function(number, number)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(test_function(x, x))) AS f SELECT f(number) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
WITH (x -> sum(test_function(x, 1))) AS f SELECT f(test_function(number, number)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'matcher';
SELECT * APPLY (x -> test_function(x, x)) APPLY sum FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;

SELECT 'the same without a lambda';
SELECT sum(test_function(number, number)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
SELECT sum(test_function(test_function(number, number), 1)) AS s, toTypeName(s) FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL;
