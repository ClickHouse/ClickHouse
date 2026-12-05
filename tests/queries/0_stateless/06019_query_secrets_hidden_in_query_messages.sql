-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- A value the query text hides, like the key of `encrypt`, is hidden in the messages of the query too: an error can
-- quote it. Other values of the query stay visible.
SELECT encrypt('aes-128-ecb', 'x', 'SECRET_06019_KEY'), throwIf(1, 'echo SECRET_06019_KEY and visible_06019'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The key can contain a quote, escaped in the literal.
SELECT encrypt('aes-128-ecb', 'x', 'ab\')06019_escape'), throwIf(1, 'echo ab\')06019_escape'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log, text_log;

SELECT 'exception', extract(exception, 'DB::Exception: (.*?): while executing')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND query LIKE '%SELECT encrypt%'
ORDER BY event_time_microseconds;

SELECT 'exception_leaks', count()
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND exception LIKE '%SECRET\_06019\_KEY%';

SELECT 'text_log_leaks', count()
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query LIKE '%SELECT encrypt%')
    AND arrayExists(x -> x LIKE '%SECRET\_06019\_KEY%', [message, value1, value2, value3, value4, value5, value6, value7, value8, value9, value10]);
