-- With `group_by_use_nulls`, the projection is resolved after GROUP BY, and it must give the same results as when it is resolved in order.

SET enable_analyzer = 1;
SET group_by_use_nulls = 1;

-- A positional GROUP BY key after an `untuple` item that needs the Nullable key: the number of its columns is known without resolving it,
-- also through `materialize`.
SELECT untuple(materialize(tuple(getSubcolumn(c, 'null')))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 2 WITH ROLLUP
ORDER BY ALL;

-- A constant `if` or `multiIf` is replaced by its live branch, which may be a list of columns.
SELECT untuple(tuple(if(1, untuple(tuple(c, c + 1)), no_such))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3 WITH ROLLUP
ORDER BY ALL;

SELECT untuple(tuple(multiIf(0, 1, 1, untuple(tuple(c, c + 1)), no_such))), c
FROM (SELECT number AS c FROM numbers(3))
GROUP BY 3 WITH ROLLUP
ORDER BY ALL;

-- An invalid alias in an unreachable branch of a condition.
WITH toUInt8('bad') AS a
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(if(1, 1, a), 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL;

-- The same alias in a reachable branch is an error.
WITH toUInt8('bad') AS a
SELECT * APPLY (x -> getSubcolumn(x, 'null'))
         APPLY (x -> if(a, 0, x)) APPLY sum
FROM numbers(3)
GROUP BY number WITH ROLLUP
ORDER BY ALL; -- { serverError CANNOT_PARSE_TEXT }

-- A window function in the body of a called lambda uses the named window as of the call, not as rewritten by a following `REPLACE`.
WITH (() -> count() OVER w) AS f
SELECT t.c, f() AS cnt, max(* REPLACE (intDiv(c, 2) AS c))
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY t.c WITH ROLLUP
WINDOW w AS (PARTITION BY c)
ORDER BY ALL;

-- The same through a nested call, and a call after the `REPLACE` sees the rewritten window.
WITH (() -> count() OVER w) AS g, (() -> g()) AS f
SELECT t.c, f() AS cnt, max(* REPLACE (intDiv(c, 2) AS c)), f() AS cnt2
FROM (SELECT number AS c FROM numbers(4)) AS t
GROUP BY t.c WITH ROLLUP
WINDOW w AS (PARTITION BY c)
ORDER BY ALL;
