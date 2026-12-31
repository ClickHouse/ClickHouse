-- The subquery check of the function composition operator `|` walks a FROM subquery nested 28 deep once.
-- A walk that doubles per level takes minutes here, and `max_execution_time` is checked only after it.
SELECT arrayMap((_1 + 0) | (x -> x + (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 FROM (SELECT 1)))))))))))))))))))))))))))))), [1]) SETTINGS max_execution_time = 10;

-- An outer reference is found at any depth of the FROM subqueries, in ON, in ARRAY JOIN, in table function
-- arguments and in a nested join tree; a name bound inside the subquery is not one.
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT 1 FROM (SELECT 1 FROM (SELECT y)))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT count() FROM (SELECT 1 AS a) AS l JOIN (SELECT 1 AS b) AS r ON l.a = y)), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT sum(a) FROM (SELECT 1) ARRAY JOIN [y] AS a)), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT count() FROM numbers(y))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT 1 FROM (SELECT 1 FROM (SELECT 1 AS z) AS t JOIN (SELECT y) AS s ON 1))), [1]) FROM (SELECT 100 AS y); -- { serverError NOT_IMPLEMENTED }
SELECT arrayMap((x -> x + 1) | (y -> y + (SELECT max(y) FROM (SELECT y FROM (SELECT 5 AS y)))), [1]) FROM (SELECT 100 AS y);
