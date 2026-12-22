-- Tags: no-old-analyzer

-- Verifies `log_query_plans_query_regexp`: a query has its plan captured only if its text matches the
-- regular expression, as function `match` matches it. A query that is not captured still writes its
-- `system.query_log` rows, with an empty `query_plan` column.
--
-- The settings are given with `SET`, not in the `SETTINGS` clause of the queries, whose text would
-- then hold the expression itself. Rows are matched on `log_comment` rather than on the query text,
-- and on `currentDatabase()` so a parallel run cannot be seen.

DROP TABLE IF EXISTS t;

CREATE TABLE t (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number % 10, number FROM numbers(1000);

SET log_queries = 1, log_queries_probability = 1, log_query_plans = 1;

-- The default, an empty expression, captures any plan.
SET log_comment = '06038_default';
SELECT count() FROM t FORMAT Null;

-- A match of any part of the text is enough.
SET log_comment = '06038_matches', log_query_plans_query_regexp = 'GROUP BY';
SELECT k, count() FROM t GROUP BY k FORMAT Null;

-- No match: no plan, but the row is still written.
SET log_comment = '06038_no_match';
SELECT v FROM t ORDER BY v LIMIT 3 FORMAT Null;

-- Case matters, unless the expression starts with `(?i)`.
SET log_comment = '06038_case', log_query_plans_query_regexp = 'group by';
SELECT k, count() FROM t GROUP BY k FORMAT Null;

SET log_comment = '06038_caseless', log_query_plans_query_regexp = '(?i)group by';
SELECT k, count() FROM t GROUP BY k FORMAT Null;

-- A comment is part of the text, so it can mark the queries to capture.
SET log_comment = '06038_comment', log_query_plans_query_regexp = '/[*] profile [*]/';
SELECT /* profile */ count() FROM t FORMAT Null;

SET log_comment = '06038_no_comment';
SELECT count() FROM t FORMAT Null;

-- `.` matches a line break, as in function `match`.
SET log_comment = '06038_line_break', log_query_plans_query_regexp = 'count[(][)].*FROM t';
SELECT count()
FROM t FORMAT Null;

-- With query parameters, the text is the query formatted with their values in it, as the `query`
-- column holds it.
SET param_n = 7;

SET log_comment = '06038_parameter_value', log_query_plans_query_regexp = '7';
SELECT count() FROM t WHERE k = {n:UInt64} FORMAT Null;

SET log_comment = '06038_parameter_placeholder', log_query_plans_query_regexp = '[{]n:UInt64[}]';
SELECT count() FROM t WHERE k = {n:UInt64} FORMAT Null;

-- A credential in the text, like the password in a URL, is hidden before the match, as it is in the
-- `query` column.
SET log_comment = '06038_credential_value', log_query_plans_query_regexp = 'needle_password';
SELECT 'https://user:needle_password@example.com/path' FORMAT Null;

SET log_comment = '06038_credential_hidden', log_query_plans_query_regexp = 'https://.HIDDEN.@example';
SELECT 'https://user:needle_password@example.com/path' FORMAT Null;

-- It applies together with the sampling: a matching query that is not selected has no plan.
SET log_comment = '06038_not_sampled', log_query_plans_query_regexp = 'GROUP BY', log_query_plans_probability = 0;
SELECT k, count() FROM t GROUP BY k FORMAT Null;

-- In the `SETTINGS` clause, the expression is part of the text it is matched against.
SET log_comment = '06038_settings_clause', log_query_plans_probability = 1, log_query_plans_query_regexp = '';
SELECT v FROM t ORDER BY v LIMIT 3 SETTINGS log_query_plans_query_regexp = 'GROUP BY' FORMAT Null;

-- An expression that is not valid fails the query, but only where it is matched: without
-- `log_query_plans`, nothing is.
SET log_comment = '06038_invalid', log_query_plans_query_regexp = '(';
SELECT count() FROM t FORMAT Null; -- { serverError CANNOT_COMPILE_REGEXP }

SET log_comment = '06038_invalid_unused', log_query_plans = 0;
SELECT count() FROM t FORMAT Null;

SET log_comment = '', log_query_plans_query_regexp = '';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    type,
    count(),
    countIf(toJSONString(query_plan) != '{}'),
    groupUniqArray(exception_code),
    -- Only the query of `06038_line_break` spans two lines, so only it needs `.` to match a line break.
    countIf(position(query, '\n') > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type != 'QueryStart' AND query_kind = 'Select'
    AND startsWith(log_comment, '06038_')
GROUP BY log_comment, type
ORDER BY log_comment, type;

DROP TABLE t;
