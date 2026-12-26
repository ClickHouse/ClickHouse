-- With `group_by_use_nulls` a transformer of `APPLY` that does not depend on its argument is resolved before GROUP BY.
-- These transformers do depend on the argument and the input-consuming aggregate argument is rejected.

SET enable_analyzer = 1;

-- An alias on a call of a lambda that produces a list of columns does not name a column of the subquery.
WITH (y -> untuple(y)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT f((1, 2)) AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- The same when the lambda has the name of a known function.
WITH (y -> untuple(y)) AS abs
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT abs((1, 2)) AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- A lambda defined in the subquery itself.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (WITH (y -> untuple(y)) AS g SELECT g((1, 2)) AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- An alias takes over a column that is ambiguous between joined tables.
WITH x AS v
SELECT COLUMNS('^c$')
       APPLY (x -> getSubcolumn(x, 'null'))
       APPLY (x -> v) APPLY sum
FROM (SELECT number AS c, 5 AS v FROM numbers(3)) AS t
CROSS JOIN (SELECT 6 AS v) AS u
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1, single_join_prefer_left_table = 0; -- { serverError ILLEGAL_COLUMN }

-- Controls: a plain column of the subquery shadows the argument, so the transformer is independent.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT 0 AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT abs(-1) AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
