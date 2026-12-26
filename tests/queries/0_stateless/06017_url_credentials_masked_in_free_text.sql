-- Credentials of URLs anywhere in an exception message or a log line are hidden, whatever code wrote them.

SELECT throwIf(1, 'userinfo http://user:SECRET_06017_1@localhost:8123/p ok'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, '(in file/uri https://host/x?a=1&token=SECRET_06017_2&b=2)'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'presigned https://bucket.s3.amazonaws.com/k?X-Amz-Signature=SECRET_06017_3.'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'DefaultEndpointsProtocol=https;AccountName=a;AccountKey=SECRET_06017_4;EndpointSuffix=core.windows.net'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'two: s3://user:SECRET_06017_5@b/k and \'https://h/?api_key=SECRET_06017_6\''); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'already http://[HIDDEN]@h/?token=[HIDDEN]'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'ipv6 [http://u:SECRET_06017_9@[::1]:8123/?sig=SECRET_06017_10]'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT throwIf(1, 'failover http://u:SECRET_06017_13@h/x|http://v:SECRET_06017_14@h/y'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'nested http://h/?next=http://v:SECRET_06017_15@h2/&token=SECRET_06017_16'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'apostrophe https://o\'connor:SECRET_06017_17@example.invalid/report'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT throwIf(1, 'mongodb mongodb://h/db?authMechanismProperties=AWS_SESSION_TOKEN:SECRET_06017_19'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- Out of scope, stays visible: a path segment, a parameter name that is not a credential name.
SELECT throwIf(1, 'https://host/visible_06017_7/x?mytkn=visible_06017_8'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- A quoted URL ends at its closing quote: the next literal is not taken for its userinfo.
SELECT 'https://example.invalid', 'help@example.invalid' FORMAT Null;
-- `formatted_query` is masked like `query`.
SELECT 'formatted http://u:SECRET_06017_18@h/' FORMAT Null SETTINGS log_formatted_queries = 1;

SYSTEM FLUSH LOGS query_log, text_log;

SELECT 'adjacent_literals', countIf(query NOT LIKE '%HIDDEN%') FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE '%help@example.invalid%';

SELECT 'formatted_query_leaks', count() FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND formatted_query LIKE '%SECRET\_06017\_%';

SELECT 'exception', extract(exception, 'DB::Exception: (.*?): while executing')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND query LIKE '%SELECT throwIf(1, %'
ORDER BY event_time_microseconds;

SELECT 'exception_leaks', count()
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND exception LIKE '%SECRET\_06017\_%';

SELECT 'query_leaks', count()
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query LIKE '%SECRET\_06017\_%';

SELECT 'text_log_leaks', count()
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase())
    AND arrayExists(x -> x LIKE '%SECRET\_06017\_%', [message, value1, value2, value3, value4, value5, value6, value7, value8, value9, value10]);

-- `EXPLAIN` output, unless the user can see secrets.
SELECT 'explain', explain FROM (EXPLAIN SYNTAX SELECT 'see http://u:SECRET_06017_11@h/?token=SECRET_06017_12') SETTINGS format_display_secrets_in_show_and_select = 0;
