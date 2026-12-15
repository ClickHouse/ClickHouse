-- An `APPLY` chain must not aggregate fabricated default values when the transformer consumes its input
-- through an alias of the scope that hides a lambda argument, or through a qualified column of a subquery.

SET enable_analyzer = 1;

-- `z` -> `v` -> `x`: inside the expression of the alias `z`, the argument `v` of `arrayMap` is hidden by the alias `v`.
WITH x AS v, v AS z
SELECT arrayMap(v -> tuple(
    COLUMNS('^number$') APPLY (x -> getSubcolumn(x, 'null'))
                        APPLY (x -> z) APPLY sum), [1])
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- The same with `x` directly.
WITH x AS v
SELECT arrayMap(v -> tuple(
    COLUMNS('^number$') APPLY (x -> getSubcolumn(x, 'null'))
                        APPLY (x -> v) APPLY sum), [1])
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- Without the hiding alias, `v` is the argument of `arrayMap`, and the transformer does not consume its input.
SELECT arrayMap(v -> tuple(
    COLUMNS('^number$') APPLY (x -> toString(x))
                        APPLY (x -> v) APPLY sum), [1])
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- With `analyzer_compatibility_multiple_joins_qualify_column_names`, `t.x` produces the column `t.x`, not `x`,
-- so the outer `x` refers to the argument of the lambda.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM
             (SELECT t.x FROM (SELECT 5 AS x) AS t
              CROSS JOIN (SELECT 6 AS y) AS u
              CROSS JOIN (SELECT 7 AS z) AS v)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1,
         analyzer_compatibility_multiple_joins_qualify_column_names = 1; -- { serverError ILLEGAL_COLUMN, NOT_IMPLEMENTED }

-- Without the setting, the subquery supplies `x`.
SELECT * APPLY (x -> (SELECT x FROM
             (SELECT t.x FROM (SELECT 5 AS x) AS t
              CROSS JOIN (SELECT 6 AS y) AS u
              CROSS JOIN (SELECT 7 AS z) AS v)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
