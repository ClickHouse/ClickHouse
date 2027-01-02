-- With `group_by_use_nulls`, a positional argument resolves only the `untuple` items it may refer to:
-- a later item may need the Nullable keys that are not registered yet.
SELECT c, untuple(tuple(getSubcolumn(c, 'null')))
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 1 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT c, untuple(tuple(getSubcolumn(c, 'null')))
FROM (SELECT number AS c FROM numbers(3))
GROUP BY c WITH ROLLUP
ORDER BY 1, 2
SETTINGS group_by_use_nulls = 1;

-- Out-of-bounds positions are still reported with the number of columns.
SELECT c, untuple(tuple(c, c)) FROM (SELECT number AS c FROM numbers(3)) GROUP BY 4 SETTINGS group_by_use_nulls = 1; -- { serverError BAD_ARGUMENTS }
SELECT c, untuple(tuple(c, c)) FROM (SELECT number AS c FROM numbers(3)) GROUP BY 1, 3 WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- A callable alias defined inside the lambda body takes precedence over the one of the query.
WITH (y -> 0) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(x) + arraySum(arrayMap((y -> y) AS f, [0])))
         APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

-- With `prefer_column_name_to_alias`, a source column takes precedence over the alias of the query.
WITH x AS v
SELECT COLUMNS('^number$')
       APPLY (x -> getSubcolumn(x, 'null'))
       APPLY (x -> v) APPLY sum
FROM (SELECT number, 5 AS v FROM numbers(3))
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1, prefer_column_name_to_alias = 1;
