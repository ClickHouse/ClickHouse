-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- Secrets stay hidden in the parts of messages that are shortened, also when the shortening cuts them, and
-- `query_masking_rules` still apply there: the test server hides `TOPSECRET.TOPSECRET`.

-- The failed expression in an exception message: a value the query hides.
SELECT encrypt('aes-128-ecb', 'K06323_SECRET_1234567890_ABCDEFGHIJ_KLMNOPQRSTUVWXYZ', '0123456789abcdef'), throwIf(1, concat('This is a very long error message prefix: ', 'K06323_SECRET_1234567890_', 'ABCDEFGHIJ_KLMNOPQRSTUVWXYZ')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The failed expression in an exception message: the password of a URL.
SELECT throwIf(1, concat('This is a very long error message prefix, long enough to reach the cut: https://user:', 'K06323PASSWORD@host/path')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The failed expression in an exception message: a URL that `query_masking_rules` hide.
SELECT throwIf(1, concat('This is a very long error message prefix, long enough to reach the cut: https://TOPSECRET', '@TOPSECRET.example/path')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The values of a violated constraint.
DROP TABLE IF EXISTS constrained;
CREATE TABLE constrained (url String, CONSTRAINT short CHECK length(url) < 5) ENGINE = Memory;
INSERT INTO constrained SELECT concat('https://user:', repeat('p', 95), 'K06323@host'); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO constrained SELECT concat('https://TOPSECRET', '@TOPSECRET.example/', repeat('p', 100)); -- { serverError VIOLATED_CONSTRAINT }
DROP TABLE constrained;

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', countSubstrings(exception, 'K06323') + countSubstrings(exception, 'https://user:') + countSubstrings(exception, 'TOPSECRET') AS secrets
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;

-- The description of a step of the query plan in `EXPLAIN`.
SELECT 'explain', countSubstrings(arrayStringConcat(groupArray(explain)), 'https://user:') + countSubstrings(arrayStringConcat(groupArray(explain)), 'TOPSECRET') AS secrets
FROM (EXPLAIN WITH RECURSIVE r AS (SELECT 'https://TOPSECRET@TOPSECRET.example/ xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxhttps://user:K06323PASSWORD@host/x' AS x UNION ALL SELECT x FROM r WHERE 0) SELECT * FROM r SETTINGS query_plan_max_step_description_length = 500);

-- The details of a step in `EXPLAIN tree = 1`, cut to the width of its box.
SELECT 'explain tree details', countSubstrings(arrayStringConcat(groupArray(explain)), 'https://user:') + countSubstrings(arrayStringConcat(groupArray(explain)), 'K06323') AS secrets
FROM (EXPLAIN tree = 1, actions = 1 SELECT number FROM numbers(2) WHERE toString(number) = 'https://user:K06323PASSWORD@host/path');

-- The description of a step in `EXPLAIN tree = 1`, wrapped to the width of its box.
SELECT 'explain tree description', countSubstrings(arrayStringConcat(groupArray(explain)), 'https://user:') + countSubstrings(arrayStringConcat(groupArray(explain)), 'K06323') AS secrets
FROM (EXPLAIN tree = 1 WITH RECURSIVE r AS (SELECT 'https://user:K06323PASSWORD_K06323PASSWORD_K06323PASSWORD@host/path' AS x UNION ALL SELECT x FROM r WHERE 0) SELECT * FROM r);

-- The description of a step that `EXPLAIN` cuts to `query_plan_max_step_description_length` when it prints it.
SELECT 'explain printed description', countSubstrings(arrayStringConcat(groupArray(explain)), 'https://u:') + countSubstrings(arrayStringConcat(groupArray(explain)), 'K06323') AS secrets
FROM (EXPLAIN WITH `https://u:K06323PASSWORD@host` AS MATERIALIZED (SELECT number FROM numbers(2)) SELECT * FROM `https://u:K06323PASSWORD@host` UNION ALL SELECT * FROM `https://u:K06323PASSWORD@host` SETTINGS enable_materialized_cte = 1, query_plan_max_step_description_length = 36);
SELECT 'explain tree printed description', countSubstrings(arrayStringConcat(groupArray(explain)), 'https://u:') + countSubstrings(arrayStringConcat(groupArray(explain)), 'K06323') AS secrets
FROM (EXPLAIN tree = 1 WITH `https://u:K06323PASSWORD@host` AS MATERIALIZED (SELECT number FROM numbers(2)) SELECT * FROM `https://u:K06323PASSWORD@host` UNION ALL SELECT * FROM `https://u:K06323PASSWORD@host` SETTINGS enable_materialized_cte = 1, query_plan_max_step_description_length = 36);
