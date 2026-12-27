-- A filter above a LEFT JOIN that reads the representation of more than one right-hand column.
-- `filterResultForNotMatchedRows` (src/Processors/QueryPlan/Optimizations/Utils.cpp) walks every
-- such input and collects the constants of the not-matched side once, reusing them for the
-- remaining inputs.
--
-- `isConstant(x)` returns 1 only when `x` is known during query analysis, otherwise 0
-- (FunctionDocumentation in src/Functions/isConstant.cpp). A column that a JOIN produces is not
-- known during analysis, so `isConstant` is 0 for every row of the join result, matched or not.
SET query_plan_convert_outer_join_to_inner_join = 1;

-- Every left row survives, the not-matched one (a = 3) included.
SELECT l.a, isConstant(r.b), isConstant(r.c)
FROM (SELECT number AS a FROM numbers(4)) AS l
LEFT JOIN (SELECT number AS b, number + 1 AS c FROM numbers(3)) AS r ON l.a = r.b
WHERE (isConstant(r.b) = 0) AND (isConstant(r.c) = 0)
ORDER BY l.a;

-- The extra conjunct compares the right-hand key with the left one: it is false for the
-- not-matched row (which holds the default 0 while a = 3), so only the matched rows remain.
SELECT count()
FROM (SELECT number AS a FROM numbers(4)) AS l
LEFT JOIN (SELECT number AS b, number + 1 AS c FROM numbers(3)) AS r ON l.a = r.b
WHERE (isConstant(r.b) = 0) AND (isConstant(r.c) = 0) AND (r.b = l.a);

-- The extra conjunct is false for the not-matched row and for the matched row with b = 0,
-- so two rows remain whether or not the LEFT JOIN is rewritten to an INNER one.
SELECT count()
FROM (SELECT number AS a FROM numbers(4)) AS l
LEFT JOIN (SELECT number AS b, number + 1 AS c FROM numbers(3)) AS r ON l.a = r.b
WHERE (isConstant(r.b) = 0) AND (isConstant(r.c) = 0) AND (r.b > 0);
