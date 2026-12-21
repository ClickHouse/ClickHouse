-- An expression with a lambda that is used through an alias is one node of the query tree in every place of its use.
-- The same expression that is written two times is two nodes, each with its own arguments of the lambda.
-- The comparison of an expression with a `GROUP BY` key must not depend on this.

SET enable_analyzer = 1;

SELECT 'the lambda does not use its argument';

WITH arrayMap(x -> 1, [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(arrayMap(x -> 1, [number]), arrayMap(x -> 1, [number]));

SELECT 'the lambda uses its argument';

WITH arrayMap(x -> x + 1, [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(arrayMap(x -> x + 1, [number]), arrayMap(x -> x + 1, [number]))
ORDER BY ALL;

SELECT 'the alias is in the key';

WITH arrayMap(x -> x + 1, [number]) AS a
SELECT arrayConcat(arrayMap(x -> x + 1, [number]), arrayMap(x -> x + 1, [number])), count()
FROM numbers(2)
GROUP BY arrayConcat(a, a)
ORDER BY ALL;

SELECT 'the alias is in both';

WITH arrayMap(x -> x + 1, [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(a, a)
ORDER BY ALL;

SELECT 'group_by_use_nulls';

WITH arrayMap(x -> 1, [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(arrayMap(x -> 1, [number]), arrayMap(x -> 1, [number])) WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT 'nested lambdas';

WITH arrayMap(x -> arrayMap(y -> x + y, [number]), [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(arrayMap(x -> arrayMap(y -> x + y, [number]), [number]), arrayMap(x -> arrayMap(y -> x + y, [number]), [number]))
ORDER BY ALL;

SELECT 'different lambdas are different';

WITH arrayMap(x -> x + 1, [number]) AS a
SELECT arrayConcat(a, a), count()
FROM numbers(2)
GROUP BY arrayConcat(arrayMap(x -> x + 1, [number]), arrayMap(x -> x + 2, [number])); -- { serverError NOT_AN_AGGREGATE }

-- The arguments of the two lambdas are not at the same positions.
SELECT arrayMap(x -> arrayMap(y -> x, [number]), [number]), count()
FROM numbers(2)
GROUP BY arrayMap(x -> arrayMap(y -> y, [number]), [number]); -- { serverError NOT_AN_AGGREGATE }
