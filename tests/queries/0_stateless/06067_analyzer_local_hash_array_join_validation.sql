-- An `arrayJoin` in `INTERPOLATE` or in `HAVING` with totals is allowed only inside an expression that is computed before:
-- a column of the projection, a sort key, or a GROUP BY key. These expressions are compared with the comparison
-- of the column sources by identity. `l.a` and `r.a` are columns of two subqueries with the same content:
-- `arrayJoin(r.a)` is not the `arrayJoin(l.a)` that is computed before.

SET enable_analyzer = 1;

SELECT '-- INTERPOLATE with a column of the projection';

SELECT number * 2 AS n, arrayJoin(l.a) AS y
FROM numbers(2), (SELECT [10] AS a) AS l, (SELECT [10] AS a) AS r
ORDER BY n WITH FILL INTERPOLATE (y AS arrayJoin(l.a));

SELECT number * 2 AS n, arrayJoin(l.a) AS y
FROM numbers(2), (SELECT [10] AS a) AS l, (SELECT [10] AS a) AS r
ORDER BY n WITH FILL INTERPOLATE (y AS arrayJoin(l.a) + 1);

SELECT '-- INTERPOLATE with the same expression of a column of the other subquery';

SELECT number * 2 AS n, arrayJoin(l.a) AS y
FROM numbers(2), (SELECT [10] AS a) AS l, (SELECT [10] AS a) AS r
ORDER BY n WITH FILL INTERPOLATE (y AS arrayJoin(r.a)); -- { serverError UNSUPPORTED_METHOD }

SELECT number * 2 AS n, arrayJoin(l.a) AS y
FROM numbers(2), (SELECT [10] AS a) AS l, (SELECT [10] AS a) AS r
ORDER BY n WITH FILL INTERPOLATE (y AS arrayJoin(r.a) + 1); -- { serverError UNSUPPORTED_METHOD }

SELECT number * 2 AS n, arrayJoin(l.a) AS y, r.a
FROM numbers(2), (SELECT [10] AS a) AS l, (SELECT [10] AS a) AS r
ORDER BY n WITH FILL INTERPOLATE (y AS arrayJoin(r.a) + 1); -- { serverError UNSUPPORTED_METHOD }

SELECT '-- HAVING with TOTALS and a key';

SELECT arrayJoin(l.a) AS k, r.a AS k2, count()
FROM (SELECT [1, 3] AS a) AS l, (SELECT [1, 3] AS a) AS r
GROUP BY k, k2 WITH TOTALS
HAVING arrayJoin(l.a) > 1
ORDER BY k;

SELECT '-- HAVING with TOTALS and the same expression of a column of the other subquery';

SELECT arrayJoin(l.a) AS k, r.a AS k2, count()
FROM (SELECT [1, 3] AS a) AS l, (SELECT [1, 3] AS a) AS r
GROUP BY k, k2 WITH TOTALS
HAVING arrayJoin(r.a) > 1
ORDER BY k; -- { serverError ILLEGAL_COLUMN }
