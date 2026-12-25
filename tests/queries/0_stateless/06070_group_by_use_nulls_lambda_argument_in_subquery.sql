-- A lambda argument that is used in a subquery inside of an aggregate function. The pass that made the GROUP BY keys
-- Nullable after the analysis changed the type of the lambda argument in place, but not in the subquery, and it was
-- an exception "Function y + 1024 expects argument 1 to have Nullable(UInt64) type but receives UInt64" in debug builds.
-- A subquery cannot read the argument of a lambda, so it is the same error as without `group_by_use_nulls`.

SET enable_analyzer = 1;

WITH (x -> sum(x)) AS f
SELECT toTypeName(s), f(arrayExists(y -> (y IN (SELECT 1 UNION ALL SELECT 1 GROUP BY y + 1024)), [number])) AS s
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 1; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

WITH (x -> sum(x)) AS f
SELECT toTypeName(s), f(arrayExists(y -> (y IN (SELECT 1 UNION ALL SELECT 1 GROUP BY y + 1024)), [number])) AS s
FROM numbers(3) GROUP BY number WITH ROLLUP ORDER BY ALL
SETTINGS group_by_use_nulls = 0; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

SELECT 'ok';
