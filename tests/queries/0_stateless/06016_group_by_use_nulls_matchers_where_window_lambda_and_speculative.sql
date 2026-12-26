-- Matchers under `group_by_use_nulls` must behave as without it.

-- The named window of a window function in a deferred `APPLY` lambda does not rewrite `HAVING` with its `REPLACE`.
SELECT * APPLY (x -> count() OVER w)
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY GROUPING SETS ((t.c))
HAVING c > 98
WINDOW w AS (PARTITION BY max(COLUMNS('c') REPLACE (100 - c AS c)))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- The delimiter parameter of `groupConcat` overridden by the separator argument is never resolved,
-- so its `REPLACE` does not make the unrelated `APPLY` resolve before the GROUP BY keys become Nullable.
SELECT t.COLUMNS('^c$') APPLY (x -> getSubcolumn(x, 'null')),
       length(groupConcat(toString(* REPLACE (1 AS c)))(toString(t.c), ','))
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A `REPLACE` in `WHERE` makes the GROUP BY key positional, referring to the result of `APPLY`.
SELECT * APPLY (x -> x % 2)
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE identity(* REPLACE (1 AS c))
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;

SELECT * APPLY (x -> x % 2)
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE identity(* REPLACE (1 AS c))
GROUP BY GROUPING SETS ((c))
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A nested `REPLACE` in an `APPLY` chain followed by an aggregate function rewrites the following items once.
SELECT COLUMNS('c') APPLY (x -> ignore(COLUMNS('c') REPLACE (intDiv(c, 2) AS c))) APPLY sum, c
FROM (SELECT number AS c FROM numbers(5)) AS t
GROUP BY GROUPING SETS ((t.c))
ORDER BY t.c
SETTINGS group_by_use_nulls = 0;

SELECT COLUMNS('c') APPLY (x -> ignore(COLUMNS('c') REPLACE (intDiv(c, 2) AS c))) APPLY sum, c
FROM (SELECT number AS c FROM numbers(5)) AS t
GROUP BY GROUPING SETS ((t.c))
ORDER BY t.c
SETTINGS group_by_use_nulls = 1;
