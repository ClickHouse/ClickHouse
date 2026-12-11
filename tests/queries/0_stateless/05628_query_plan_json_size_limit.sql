-- Tags: no-old-analyzer

-- `log_query_plans_max_size` bounds the text of the plan written to `system.query_log.query_plan`.
--
-- A query decides how much text its own plan contains: a join lists the columns of its inputs, so a
-- join of wide tables, or of long aliases, puts all of them into it, and the capture runs with the
-- memory tracker blocked. Without a bound, one query can make a server store, and allocate, an
-- arbitrarily large row.
--
-- A plan that does not fit is not stored truncated, because half a plan is not a plan. The row
-- is logged without a plan, and the server log says why.

SET log_query_plans = 1;

-- Comfortably within the limit: an ordinary plan is stored whole.
SELECT count() FROM numbers(10)
SETTINGS log_query_plans_max_size = 1048576, log_comment = '05628_small' FORMAT Null;

-- The input columns of the join are longer than the limit.
SELECT * FROM (SELECT number AS k, number AS v FROM numbers(3)) AS l
INNER JOIN (SELECT number AS k, number AS w FROM numbers(3)) AS r USING (k)
SETTINGS log_query_plans_max_size = 16, log_comment = '05628_over' FORMAT Null;

-- The same query with the limit off is stored whole, which is what shows the row above was
-- rejected for its size rather than for anything else about it.
SELECT * FROM (SELECT number AS k, number AS v FROM numbers(3)) AS l
INNER JOIN (SELECT number AS k, number AS w FROM numbers(3)) AS r USING (k)
SETTINGS log_query_plans_max_size = 0, log_comment = '05628_unlimited' FORMAT Null;

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    query_plan.Version AS version,
    notEmpty(query_plan.Nodes) AS has_plan
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05628_small', '05628_over', '05628_unlimited')
ORDER BY log_comment;
