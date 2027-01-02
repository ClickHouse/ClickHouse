-- A nested lambda argument shadows the argument of the `APPLY` lambda, so the body does not depend on the input.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> arraySum(arrayMap(x -> x, [0])))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> arraySum(arrayMap(y -> y, [0])))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The nested lambda uses the outer argument, so the aggregate takes the non-Nullable key.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> arraySum(arrayMap(y -> x + y, [0])))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A local lambda alias shadows an unused lambda alias of the parent scope with the same name.
WITH (x -> identity(COLUMNS('c') REPLACE (1 AS c))) AS f
SELECT *
FROM
(
    WITH (x -> 1) AS f
    SELECT * APPLY (x -> getSubcolumn(x, 'null'))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    WHERE f(1)
    GROUP BY c WITH ROLLUP
)
ORDER BY ALL
SETTINGS enable_scopes_for_with_statement = 1, group_by_use_nulls = 1;
