-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL and the `NATS` engine needs its library, which a build without libraries does not have.

-- A value the query text hides is hidden in the messages of the query too, also when the hidden part of the query is
-- not a string literal, like the arguments of `encrypt` after a column, or a numeric secret setting.

-- The hidden arguments are literals.
SELECT encrypt('aes-128-ecb', 'x', 'K06191_LITERAL_1'), throwIf(1, 'echo K06191_LITERAL_1'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The hidden arguments start with a column.
SELECT encrypt('aes-128-ecb', toString(number), 'K06191_COLUMN_02'), throwIf(1, 'echo K06191_COLUMN_02 and visible_06191') FROM numbers(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A value hidden before them.
SELECT encrypt('aes-128-ecb', 'x', 'K06191_BEFORE_03'), encrypt('aes-128-ecb', toString(number), 'K06191_COLUMN_04'), throwIf(1, 'echo K06191_BEFORE_03 K06191_COLUMN_04') FROM numbers(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- At the end of the query.
SELECT throwIf(1, 'echo K06191_AT_END_05'), encrypt('aes-128-ecb', toString(1), 'K06191_AT_END_05'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The hidden arguments start with literals and continue with an expression, with a value hidden after them.
SELECT encrypt('aes-128-cbc', 'x', 'K06191_MIXED_006', unhex('00112233445566778899aabbccddeeff')), encrypt('aes-128-ecb', 'x', 'K06191_AFTER_007'), throwIf(1, 'echo K06191_MIXED_006 K06191_AFTER_007'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- At the end of the query, with a call on a literal among the hidden arguments and a value hidden after it.
SELECT throwIf(1, 'echo K06191_NESTED_08 K06191_LAST_0009'), encrypt('aes-128-cbc', 'x', concat('K06191_NESTED_08'), 'K06191_LAST_0009'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- An identifier with a quote among the hidden arguments, first and after a literal.
SELECT encrypt('aes-128-ecb', `d'ata`, 'K06191_QUOTED_10'), throwIf(1, 'echo K06191_QUOTED_10') FROM (SELECT 'plaintext' AS `d'ata`); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-cbc', 'x', `k'ey`, 'K06191_QUOTED_11'), throwIf(1, 'echo K06191_QUOTED_11') FROM (SELECT '0123456789abcdef' AS `k'ey`); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A numeric value of a secret setting, which the error quotes.
CREATE TABLE t_nats_06191 (x String) ENGINE = NATS SETTINGS nats_url = 'localhost:4222', nats_password = 5566778899001122, nats_subjects = 's', nats_format = 'TSV'; -- { serverError BAD_GET }

SYSTEM FLUSH LOGS query_log;

-- Only the statements issued here: a Replicated database logs each DDL again from its replay, with another query_id.
SELECT 'exception', extract(exception, '(?:echo [^:]*|while setting [^ ]* to value [^ .]*)')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;

SELECT 'exception_leaks', count()
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND (exception LIKE '%K06191\_%' OR exception LIKE '%5566778899001122%');

SELECT 'errors_leaks', count()
FROM system.errors
WHERE last_error_message LIKE '%K06191\_%' OR last_error_message LIKE '%5566778899001122%';
