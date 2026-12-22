-- The composition and the placeholders are resolved only in the analyzer.

-- The column aliases of a subquery in the join tree, `AS s(y)`, replace the names of its columns.
-- A column renamed to the substituted name binds it, so the composition works: `(1 + 1) + 5`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z) AS s(y))), [1]);
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS z UNION ALL SELECT 6 AS w) AS s(y))), [1]);

-- A column renamed away from the substituted name does not bind it, so the reference is outer.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS y) AS s(z))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT 5 AS y UNION ALL SELECT 6 AS y) AS s(z))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
