-- With `group_by_use_nulls`, the matchers of the projection are expanded before `GROUP BY`.
-- These cases check that the result is the same as without the setting.

SET enable_analyzer = 1;

SELECT '-- A constant argument of a called lambda that is not a literal';
WITH ((b, y) -> if(b, 0, y)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> f(equals(1, 1), x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH ((b, y) -> if(b, 0, y)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> f(equals(1, 0), x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- A condition that refers to a constant alias';
WITH 1 AS b
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(b, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH 0 AS b
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(b, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- An alias defined inside the transformer lambda';
SELECT * APPLY (x -> getSubcolumn(x, 'null')) APPLY (x -> if(1, z, (x AS z))) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- The prefix of a named APPLY with a projection item that expands into several columns';
SELECT p_c FROM
(
    SELECT COLUMNS('^c$') APPLY (x -> toString(x), 'p_'), untuple(tuple(1, 2))
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
ORDER BY p_c
SETTINGS group_by_use_nulls = 1;

SELECT '-- A lambda named as an aggregate function or grouping';
WITH (x -> x) AS sum
SELECT sum(t.* APPLY isNull)
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY t.c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

WITH (x -> x) AS grouping
SELECT grouping(t.* APPLY isNull)
FROM (SELECT number AS c FROM numbers(3)) AS t
GROUP BY t.c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
