-- An `APPLY` chain must not aggregate fabricated default values when a subquery in `FROM` names an alias
-- whose expression produces a list of columns: `vals` produces `vals.1` and `vals.2`, so the outer `x`
-- still refers to the argument of the lambda.

SET enable_analyzer = 1;

SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM
             (WITH untuple((1, 2)) AS vals SELECT vals AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN, NOT_IMPLEMENTED }

-- The same with the alias defined in the outer query.
WITH untuple((1, 2)) AS vals
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT vals AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN, NOT_IMPLEMENTED }

-- A control: the subquery supplies `x` of a scalar alias.
SELECT * APPLY (x -> (SELECT x FROM (WITH 5 AS vals SELECT vals AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
