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

-- Many hidden values: a value after a longer one that is part of a word, and a value as part of a longer word.
SELECT encrypt('aes-128-ecb', 'K06301_MANY_00', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_01', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_02', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_03', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_04', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_05', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_06', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_07', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_08', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_09', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_10', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_11', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_12', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_13', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_14', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_15', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_16', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_17', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_18', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_MANY_19', '0123456789abcdef'), encrypt('aes-128-ecb', 'x-K06301_SUFFIX_VALUE', '0123456789abcdef'), encrypt('aes-128-ecb', 'K06301_SUFFIX_VALUE', '0123456789abcdef'), throwIf(1, 'echo K06301_MANY_07 yx-K06301_SUFFIX_VALUE K06301_MANY_08S'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:(]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
