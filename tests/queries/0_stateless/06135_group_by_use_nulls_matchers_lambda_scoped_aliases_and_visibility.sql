-- Under `group_by_use_nulls`, a transformer that fails as an aggregate function argument is accepted
-- when the following transformer does not depend on its input. The dependency check follows the aliases
-- with the scoping rules of the analyzer.

SET enable_analyzer = 1;

-- A nested lambda argument shadows an alias of the scope: the inner `y` is independent of the input.
WITH x AS y
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> arraySum(arrayMap(y -> y, [1]))) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- A constant alias defined inside the lambda folds the condition.
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(b, 0, x + (1 AS b))) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- With `prefer_column_name_to_alias`, a constant alias folds the condition if there is no column of the same name.
WITH 1 AS b
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(b, 0, x)) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1;

-- ... and does not if there is.
WITH 1 AS b
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(b, 0, x)) APPLY sum
FROM (SELECT number, 0 AS b FROM numbers(3)) GROUP BY number, b WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1; -- { serverError ILLEGAL_COLUMN }

-- The aliases defined inside a called lambda or a nested lambda are not visible outside it: `z` is `x`.
WITH x AS z, (y -> (0 AS z)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> f(0) + z) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

WITH x AS z
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> arraySum(arrayMap(y -> (0 AS z), [1])) + z) APPLY sum
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- The aliases of the outer query are not visible from a subquery with `enable_global_with_statement = 0`,
-- so `abs` is the builtin function and its `REPLACE` does not apply to `GROUP BY`.
WITH (x -> identity(COLUMNS('c') REPLACE (1 AS c))) AS abs
SELECT * FROM
(
    SELECT * APPLY (x -> getSubcolumn(x, 'null'))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    WHERE abs(1)
    GROUP BY c WITH ROLLUP
)
ORDER BY ALL
SETTINGS enable_global_with_statement = 0, enable_scopes_for_with_statement = 1, group_by_use_nulls = 1;
