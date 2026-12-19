-- Tags: no-old-analyzer

-- `log_query_plans_max_size` bounds the document written to `system.query_log.query_plan`.
--
-- A query decides how large its own plan is: the number of its steps, and the input columns of its
-- joins, whose names can hold the text of an expression. Without a bound, one query can make a server
-- store, and allocate, an arbitrarily large row.
--
-- A plan that does not fit is not stored truncated, because half a document is not a plan. The row
-- has no plan, the empty document.

SET log_query_plans = 1;

-- Comfortably within the limit: an ordinary plan is stored whole.
SELECT count() FROM numbers(10)
SETTINGS log_query_plans_max_size = 1048576, log_comment = '05628_small' FORMAT Null;

-- The document of this plan is several hundred bytes.
SELECT count() FROM numbers(10)
SETTINGS log_query_plans_max_size = 256, log_comment = '05628_over' FORMAT Null;

-- The same query with the limit off is stored whole, which is what shows the row above was
-- rejected for its size rather than for anything else about it.
SELECT count() FROM numbers(10)
SETTINGS log_query_plans_max_size = 0, log_comment = '05628_unlimited' FORMAT Null;

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    toString(query_plan) = '{}' AS no_plan,
    length(toString(query_plan)) > 256 AS over_limit
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND log_comment IN ('05628_small', '05628_over', '05628_unlimited')
ORDER BY log_comment;
