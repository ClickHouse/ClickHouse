-- With `group_by_use_nulls` the matchers of the projection are expanded before GROUP BY.

SET enable_analyzer = 1;

-- A `REPLACE` transformer of a grouping set makes a key of a following grouping set positional,
-- and the position refers to a column of `untuple`.
SELECT untuple(tuple(t.c, t.c + 1))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS
    ((t.c), (COLUMNS('^c$') REPLACE (2 AS c)), (c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A matcher in a window definition keeps its names in the name of the window function.
SELECT `count() OVER (PARTITION BY p_c)` FROM
(
    SELECT count() OVER (
        PARTITION BY COLUMNS('^c$') APPLY (x -> toString(x), 'p_'))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
SETTINGS group_by_use_nulls = 1;

SELECT `count() OVER (ORDER BY p_c ASC)` FROM
(
    SELECT count() OVER (
        ORDER BY COLUMNS('^c$') APPLY (x -> toString(x), 'p_'))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- With `prefer_column_name_to_alias` the column `cond` takes precedence over the alias, so its `REPLACE` does not rewrite GROUP BY.
WITH identity(COLUMNS('^c$') REPLACE (1 AS c)) AS cond
SELECT COLUMNS('^c$') APPLY (x -> getSubcolumn(x, 'null'))
FROM (SELECT number AS c, 1 AS cond FROM numbers(3)) AS t
WHERE cond
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1;

-- A `Bool` key is not a positional argument.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
FROM numbers(3)
GROUP BY number, true WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The alias of `untuple` is not a column of the subquery, so `x` refers to the lambda argument.
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> (SELECT x FROM (SELECT untuple((1, 2)) AS x)))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }
