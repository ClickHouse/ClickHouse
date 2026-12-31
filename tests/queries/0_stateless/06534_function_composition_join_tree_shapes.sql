-- The composition and the placeholders are resolved only in the analyzer.

-- `f | g` is resolved by inlining `f` into `g`, and a subquery cannot reference the argument of
-- an explicit lambda (docs/reference/operators/index.mdx, "Function Composition Operator").
-- So a subquery in an operand decides between the inlined value and `NOT_IMPLEMENTED` by
-- whether its join tree references the argument that the composition substitutes. The shape of
-- the join tree is what the walk follows, and each shape has to be checked on both sides.

-- The left table expression of a `JOIN` references `y`, so the composition is rejected.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT count() FROM (SELECT y) AS l JOIN (SELECT 1 AS b) AS r ON 1)), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }

-- Neither table expression of the `JOIN` and not its `ON` expression references `y`: the join
-- tree is local, the composition is inlined and `y` is the value of the left operand, not the
-- outer column 100. `(1 + 1) + 1`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT count() FROM (SELECT 1 AS a) AS l JOIN (SELECT 1 AS b) AS r ON l.a = r.b)), [1]) FROM (SELECT 100 AS y);

-- The same for a `CROSS JOIN`, where the join tree is a list of table expressions and none of
-- them references `y`.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT count() FROM (SELECT 1 AS a) AS l, (SELECT 2 AS b) AS r)), [1]) FROM (SELECT 100 AS y);

-- The table expression that an `ARRAY JOIN` is applied to references `y`, so the composition is
-- rejected even though the `ARRAY JOIN` expression itself is a constant.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT sum(a) FROM (SELECT y AS c) ARRAY JOIN [1] AS a)), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
