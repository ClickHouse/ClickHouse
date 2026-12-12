-- Tags: no-parallel
-- Tag no-parallel: SQL user defined functions are global, so concurrent runs of the test would drop the function of each other.

-- With `group_by_use_nulls`, the matchers of the projection are expanded before `GROUP BY`.
-- These cases check that the result is the same as without the setting.

SET enable_analyzer = 1;

DROP FUNCTION IF EXISTS udf_06070_ignore_input;
DROP FUNCTION IF EXISTS udf_06070_replace_c;

SELECT '-- A SQL user defined function that ignores the input of the next transformer';
CREATE FUNCTION udf_06070_ignore_input AS y -> 0;
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> udf_06070_ignore_input(x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
DROP FUNCTION udf_06070_ignore_input;

SELECT '-- A constant argument of a lambda alias is bound in its body';
WITH ((b, y) -> if(b, 0, y)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(1, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
WITH ((b, y) -> if(b, 0, y)) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }
-- The argument of a nested lambda shadows the bound one.
WITH ((b, y) -> arraySum(arrayMap(b -> if(b, 0, y), [0]))) AS f
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> f(1, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- An alias of the input is a use of the input';
WITH x + 1 AS v
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> v) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError ILLEGAL_COLUMN }

SELECT '-- An identifier alias of a SQL user defined function does not replace a builtin function';
CREATE FUNCTION udf_06070_replace_c AS (x -> identity(COLUMNS('c') REPLACE (1 AS c)));
WITH udf_06070_replace_c AS abs
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE abs(1)
GROUP BY c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;
DROP FUNCTION udf_06070_replace_c;

SELECT '-- A matcher in the live branch of a constant if keeps the invalid branch droppable';
SELECT * FROM
(
    SELECT if(1, t.*, no_such)
    FROM (SELECT number AS a, number + 1 AS b FROM numbers(3)) AS t
    GROUP BY t.a, t.b WITH ROLLUP
    SETTINGS group_by_use_nulls = 0
)
ORDER BY ALL;
SELECT * FROM
(
    SELECT if(1, t.*, no_such)
    FROM (SELECT number AS a, number + 1 AS b FROM numbers(3)) AS t
    GROUP BY t.a, t.b WITH ROLLUP
    SETTINGS group_by_use_nulls = 1
)
ORDER BY ALL;

SELECT '-- The REPLACE of an invalid unreachable branch does not rewrite WHERE';
SELECT if(1, t.c, plus(no_such, COLUMNS('^c$') REPLACE (0 AS c)))
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE c > 0
GROUP BY t.c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 0;
SELECT if(1, t.c, plus(no_such, COLUMNS('^c$') REPLACE (0 AS c)))
FROM (SELECT number AS c FROM numbers(3)) AS t
WHERE c > 0
GROUP BY t.c WITH ROLLUP
ORDER BY ALL
SETTINGS group_by_use_nulls = 1;

SELECT '-- A named APPLY keeps its prefix';
SELECT p_c
FROM
(
    SELECT COLUMNS('^c$') APPLY (x -> toString(x), 'p_')
    FROM (SELECT number AS c FROM numbers(3)) AS t
    GROUP BY t.c WITH ROLLUP
)
ORDER BY p_c
SETTINGS group_by_use_nulls = 1;
