-- With `group_by_use_nulls`, a `REPLACE` transformer reached through an earlier grouping set or through an alias
-- referenced by `WHERE` rewrites a following `GROUP BY` key into a positional argument, so the projection item
-- it refers to has to be expanded before `GROUP BY`.

SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((COLUMNS('c') REPLACE (1 AS c)), (c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '---';

WITH identity(* REPLACE (1 AS c)) AS cond
SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE cond
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '---';

-- The same without `group_by_use_nulls`.
WITH identity(* REPLACE (1 AS c)) AS cond
SELECT * APPLY (x -> x % 2), count()
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE cond
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;

SELECT '---';

-- A wide argument list of an ordinary function.
SELECT length(concat(c, c, c, c, c, c, c, c, c, c, c, c, c, c, c, c)) FROM (SELECT toString(number) AS c FROM numbers(2)) GROUP BY c WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;
