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

-- A `SEMI`/`ANTI JOIN` can hide one of its sides, a column of that side does not bind the name after the join.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS z) AS r(y) ON 1)), [1]) FROM (SELECT 100 AS y) SETTINGS semi_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS l(y) RIGHT ANTI JOIN (SELECT 1 AS a) AS r ON l.y = r.a)), [1]) FROM (SELECT 100 AS y) SETTINGS anti_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS y) AS r ON 1)), [1]) FROM (SELECT 100 AS y) SETTINGS semi_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(l.a) FROM (SELECT 1 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS z) AS r(y) ON 1 JOIN (SELECT 100 AS c) AS t ON t.c = y)), [1]) FROM (SELECT 100 AS y) SETTINGS semi_join_include_columns_from_both_sides = 0; -- { serverError NOT_IMPLEMENTED }

-- The other side, the `ON` expression of the join itself, and a join that hides nothing still see the column.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS l(y) LEFT SEMI JOIN (SELECT 5 AS a) AS r ON l.y = r.a)), [1]) SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(l.a) FROM (SELECT 5 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS z) AS r(y) ON l.a = y)), [1]) SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(t.k) FROM (SELECT 1 AS a) AS l JOIN (SELECT 1 AS z) AS r(y) ON l.a = y RIGHT SEMI JOIN (SELECT 1 AS k) AS t ON t.k = l.a)), [1]) SETTINGS semi_join_include_columns_from_both_sides = 0;
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l LEFT SEMI JOIN (SELECT 5 AS z) AS r(y) ON 1)), [1]) FROM (SELECT 100 AS y) SETTINGS semi_join_include_columns_from_both_sides = 1;

-- A subquery in the `ON` expression does not expose its columns to the query.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 1 AS a) AS l JOIN (SELECT 1 AS b) AS r ON l.a = r.b AND l.a IN (SELECT 1 AS y))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
