-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- A value the query hides is hidden whole in its messages, also when it contains credentials that are hidden anyway,
-- and a credential that overlaps a hidden value is hidden together with it.

-- An Azure account key.
SELECT encrypt('aes-128-ecb', 'K06322 AccountKey=AZURE_KEY;K06322_TAIL', '0123456789abcdef'), throwIf(1, concat('echo K06322 Account', 'Key=AZURE_KEY;K06322_TAIL')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A URL with a password.
SELECT encrypt('aes-128-ecb', 'K06322 https://user:URL_PASSWORD@host/path K06322_TAIL', '0123456789abcdef'), throwIf(1, concat('echo K06322 https://user:URL_', 'PASSWORD@host/path K06322_TAIL')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value is the beginning of a URL with a password.
SELECT encrypt('aes-128-ecb', 'https://user', '0123456789abcdef'), throwIf(1, concat('echo https://user:', 'URL_', 'PASSWORD@host/path')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value is the name of an Azure key.
SELECT encrypt('aes-128-ecb', 'AccountKey', '0123456789abcdef'), throwIf(1, concat('echo Account', 'Key=AZURE_', 'KEY')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A URL with an apostrophe, which ends the URL when the message quotes it with apostrophes.
SELECT encrypt('aes-128-ecb', 'https://user:pw@host/a\'b?token=TOKEN_SECRET', '0123456789abcdef'), throwIf(1, concat('echo ', char(39), 'https://user:pw@host/a', char(39), 'b?token=TOKEN_', 'SECRET', char(39))); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, '(echo .*?): while executing')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
