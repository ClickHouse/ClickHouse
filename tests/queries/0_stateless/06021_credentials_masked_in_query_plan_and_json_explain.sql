-- Tags: no-parallel-replicas
-- no-parallel-replicas: the plan of a query with parallel replicas is captured differently.

-- `EXPLAIN` with `json = 1` writes `/` unescaped, so its URLs are masked like in the text output.
SELECT 'json_explain_leaks', countIf(explain LIKE '%SECRET\_06021\_1%')
FROM (EXPLAIN PLAN actions = 1, json = 1 SELECT 'https://h/?token=SECRET_06021_1')
SETTINGS format_display_secrets_in_show_and_select = 0;

-- The texts of `query_plan` are masked like the query text, including a URL from the definition of a view.
DROP VIEW IF EXISTS v_06021;
CREATE VIEW v_06021 AS SELECT number FROM numbers(1) WHERE toString(number) != 'https://u:SECRET_06021_2@host/';
SELECT * FROM v_06021 FORMAT Null SETTINGS log_queries = 1, log_query_plans = 1, log_query_plans_probability = 1, log_comment = 'mask_06021_view';
SELECT 'x https://h/?token=SECRET_06021_3' FORMAT Null SETTINGS log_queries = 1, log_query_plans = 1, log_query_plans_probability = 1, log_comment = 'mask_06021_literal';
-- The statistics of a join report the columns of its inputs.
SELECT ignore(l.*, r.*)
FROM (SELECT number, 'https://u:SECRET_06021_4@host/' FROM numbers(2)) AS l
INNER JOIN (SELECT number FROM numbers(2)) AS r USING number
FORMAT Null SETTINGS log_queries = 1, log_query_plans = 1, log_query_plans_probability = 1, query_plan_join_swap_table = 'false', log_comment = 'mask_06021_join';
DROP VIEW v_06021;

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, isNotNull(query_plan) AND toString(query_plan) != '', position(toString(query_plan), 'SECRET_06021') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'mask\_06021\_%'
ORDER BY log_comment;
