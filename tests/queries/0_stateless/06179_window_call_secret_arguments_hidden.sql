-- The parser marks any call followed by `OVER` as a window function, also one that cannot be. Its secrets are
-- hidden in the logged query and in the error, as for an ordinary call.
SELECT encrypt('aes-128-ecb', 'SECRET_06179_DATA', 'SECRET_06179_KEY') OVER (); -- { serverError UNKNOWN_FUNCTION }
SELECT remote('127.0.0.1', 'default', 't', 'user', 'SECRET_06179_PASSWORD') OVER (); -- { serverError UNKNOWN_FUNCTION }

SYSTEM FLUSH LOGS query_log;

SELECT count(), countIf(query LIKE '%[HIDDEN]%'), countIf(query LIKE '%SECRET\_06179%' OR exception LIKE '%SECRET\_06179%')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'ExceptionBeforeStart';
