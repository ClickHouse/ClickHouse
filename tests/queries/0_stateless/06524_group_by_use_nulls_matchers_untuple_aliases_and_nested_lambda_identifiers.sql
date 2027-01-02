-- Positional GROUP BY key after an `untuple` item whose values need the Nullable key:
-- the number of columns is known through an alias of the tuple and through `assumeNotNull`.
WITH tuple(getSubcolumn(c, 'null')) AS v
SELECT untuple(v), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 2 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT untuple(assumeNotNull(tuple(getSubcolumn(c, 'null')))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 2 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A chain of aliases and an already resolved alias.
WITH tuple(getSubcolumn(c, 'null'), 1) AS v, v AS w
SELECT untuple(w), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT tuple(1, 2) AS v, untuple(v), c
FROM (SELECT number AS c FROM numbers(2))
GROUP BY 4 WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

-- A named lambda passed to `arrayMap` inside another callable keeps the definition of the named window
-- as of the place of the call, before the following `REPLACE` rewrites it.
WITH (x -> count() OVER w) AS f,
     (() -> arrayMap(f, [1])) AS g
SELECT t.c, g() AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY GROUPING SETS ((t.c))
WINDOW w AS (PARTITION BY c)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH (x -> count() OVER w) AS f,
     (() -> arrayMap(f, [1])) AS g
SELECT t.c, g() AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY GROUPING SETS ((t.c))
WINDOW w AS (PARTITION BY c)
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;

-- A matcher in a window written in place does not change the named windows.
WITH (x -> x) AS f
SELECT f(number) AS a, count() OVER (PARTITION BY COLUMNS('number')) AS b, f(number) AS c, count() OVER w AS d
FROM numbers(2)
GROUP BY number WITH ROLLUP
WINDOW w AS (PARTITION BY number)
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
