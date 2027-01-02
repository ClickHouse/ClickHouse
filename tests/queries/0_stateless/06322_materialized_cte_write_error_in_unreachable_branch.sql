-- A scalar subquery in the unreachable branch of `if` or `multiIf` with a constant condition runs during analysis and its
-- exception is ignored. If it failed after it claimed a MATERIALIZED CTE for writing, the other references must still
-- write the CTE.

SET enable_materialized_cte = 1;

-- The CTE fails while it is written: the query fails with the CTE's error.
WITH c AS MATERIALIZED (SELECT throwIf(1) AS x)
SELECT if(0, (SELECT x FROM c, c AS c2), 5), (SELECT x FROM c, c AS c2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

WITH c AS MATERIALIZED (SELECT throwIf(1) AS x)
SELECT multiIf(0, (SELECT x FROM c, c AS c2), 5), (SELECT x FROM c, c AS c2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

WITH c AS MATERIALIZED (SELECT throwIf(number = 3, 'boom') AS x FROM numbers(10)),
     d AS MATERIALIZED (SELECT * FROM c WHERE x >= 0)
SELECT if((SELECT 0), (SELECT sum(x) FROM d), 5) AS a, (SELECT max(x) FROM d) AS b; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The main query reads the CTE.
WITH c AS MATERIALIZED (SELECT throwIf(1) AS x)
SELECT if(0, (SELECT x FROM c, c AS c2), 5) FROM c, c AS c2; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The CTE plan has an IN set, so it must be optimized again before it is written again.
WITH c AS MATERIALIZED (SELECT throwIf(number = 3, 'boom') AS x FROM numbers(10) WHERE number IN (SELECT number FROM numbers(5)))
SELECT if(0, (SELECT max(x) FROM c, c AS c2), 5), (SELECT max(x) FROM c, c AS c2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The CTE plan fails while it is optimized: the query fails as it does without the unreachable branch.
WITH c AS MATERIALIZED (SELECT number AS x FROM numbers(10) WHERE number IN (SELECT number FROM numbers(5)))
SELECT if(0, (SELECT count() FROM c, c AS c2), 5), (SELECT sum(x) FROM c, c AS c2)
SETTINGS query_plan_max_optimizations_to_apply = 1; -- { serverError TOO_MANY_QUERY_PLAN_OPTIMIZATIONS }

-- The unreachable branch fails while its pipeline is built, before the CTE is written: the query succeeds.
WITH c AS MATERIALIZED (SELECT 1 AS x)
SELECT if(0, (SELECT max(x) FROM c, c AS c2, numbers(100)), 5), (SELECT count() FROM c, c AS c2)
SETTINGS max_rows_to_read = 10;

WITH c AS MATERIALIZED (SELECT 1 AS x)
SELECT if(0, (SELECT max(x) FROM c, c AS c2, numbers(100)), 5), count() FROM c, c AS c2
SETTINGS max_rows_to_read = 10;

-- Already correct before the fix.
WITH c AS MATERIALIZED (SELECT throwIf(1) AS x)
SELECT (SELECT x FROM c, c AS c2), if(0, (SELECT x FROM c, c AS c2), 5); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

WITH c AS MATERIALIZED (SELECT 1 AS x)
SELECT if(0, (SELECT count() FROM c, c AS c2), 5), (SELECT count() FROM c, c AS c2);

SELECT if(0, (SELECT throwIf(1)), 5);
