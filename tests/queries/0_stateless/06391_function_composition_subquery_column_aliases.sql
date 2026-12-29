-- The composition and the placeholders are resolved only in the analyzer.

-- The column aliases of a subquery in the join tree, `AS s(y)`, replace the names of its columns.
-- A column renamed to the substituted name binds it, so the composition works: `(1 + 1) + 5`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS s(y))), [1]);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z UNION ALL SELECT 6 AS w) AS s(y))), [1]);

-- A column renamed away from the substituted name does not bind it, so the reference is outer.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS y) AS s(z))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS y UNION ALL SELECT 6 AS y) AS s(z))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }

-- A column that binds the substituted name does not bind a member access on it: the renamed scalar
-- has no member `a`, so `y.a` goes on to the outer tuple. The reference stays outer.
SELECT arrayMap((x -> CAST(tuple(x + 1), 'Tuple(a UInt8)')) | (y -> y.a + (SELECT max(y.a) FROM (SELECT 5 AS z) AS s(y))), [1]) FROM (SELECT CAST(tuple(100), 'Tuple(a UInt8)') AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> CAST(tuple(x + 1), 'Tuple(a UInt8)')) | (y -> y.a + (SELECT max(y.a) FROM (SELECT 5 AS z UNION ALL SELECT 6 AS w) AS s(y))), [1]) FROM (SELECT CAST(tuple(100), 'Tuple(a UInt8)') AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> CAST(tuple(x + 1), 'Tuple(a UInt8)')) | (y -> y.a + (SELECT max(y.a) FROM (SELECT 5 AS y) AS s)), [1]) FROM (SELECT CAST(tuple(100), 'Tuple(a UInt8)') AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> CAST(tuple(x + 1), 'Tuple(a UInt8)')) | (y -> y.a + (SELECT max(y.a) FROM (SELECT 5 AS z) ARRAY JOIN [1] AS y)), [1]) FROM (SELECT CAST(tuple(100), 'Tuple(a UInt8)') AS y); -- { serverError NOT_IMPLEMENTED }

-- The binding holds in every clause of the query and in a scalar subquery in it.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS s(y) WHERE y > 1 GROUP BY y ORDER BY y)), [1]);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT (SELECT max(y)) FROM (SELECT 5 AS z) AS s(y))), [1]);

-- Next to a join the column is not visible everywhere: not in the `ON` expression of an earlier join, and not after a
-- `SEMI`/`ANTI JOIN` that hides its side. The column aliases are not used there, so the reference stays outer.
WITH 100 AS y SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(l.a) FROM (SELECT 1 AS a) AS l INNER JOIN (SELECT 1 AS b) AS r ON l.a = r.b AND l.a = y INNER JOIN (SELECT 5 AS z) AS t(y) ON 1)), [1]); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS z) AS r(y) ON 1)), [1]) FROM (SELECT 100 AS y) SETTINGS semi_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS l(y) RIGHT ANTI JOIN (SELECT 1 AS a) AS r ON l.y = r.a)), [1]) FROM (SELECT 100 AS y) SETTINGS anti_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(a) FROM (SELECT [5] AS z) AS s(y) ARRAY JOIN y AS a)), [1]); -- { serverError NOT_IMPLEMENTED }

-- A column with an ordinary alias still binds the name in the `ON` expression of its join and in an `ARRAY JOIN` over it.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(l.a) FROM (SELECT 1 AS a) AS l INNER JOIN (SELECT 1 AS y) AS r ON l.a = y)), [1]);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l INNER JOIN (SELECT 5 AS y) AS r(y) ON 1)), [1]);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(t.k) FROM (SELECT [1] AS y) AS l ARRAY JOIN y AS a RIGHT SEMI JOIN (SELECT 1 AS k) AS t ON t.k = a)), [1]) SETTINGS semi_join_include_columns_from_both_sides = 0;
