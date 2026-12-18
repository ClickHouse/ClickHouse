-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- The values a query hides are hidden in its messages, also when one value starts with another, and when a value
-- is short once unescaped.

-- One hidden value starts with the other: the message shows both.
SELECT encrypt('aes-128-ecb', 'K06301_SHARED', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_SHARED_LONGER', '0123456789abcdef'), throwIf(1, 'echo K06301_SHARED_LONGER and K06301_SHARED'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A value of 8 bytes with an escaped quote, which the message shows unescaped in 7 bytes.
SELECT encrypt('aes-128-ecb', 'K0\'6301', '0123456789abcdef'), throwIf(1, 'echo K0''6301 end'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value as part of a longer word stays.
SELECT encrypt('aes-128-ecb', 'K06301_WORD', '0123456789abcdef'), throwIf(1, 'echo K06301_WORDS'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:(]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
