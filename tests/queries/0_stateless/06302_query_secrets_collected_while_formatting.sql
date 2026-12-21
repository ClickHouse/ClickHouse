-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- The values a query hides in its text are hidden in its messages too, also when a hidden value is the text of the
-- marker itself, and when it has a byte that the query text escapes.

-- A hidden value that is `[HIDDEN]`, before another one.
SELECT encrypt('aes-128-ecb', '[HIDDEN]', 'K06302_MARKER_01'), throwIf(1, 'echo K06302_MARKER_01'); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value with a tab, which the message shows as it is.
SELECT encrypt('aes-128-ecb', 'K06302\tTAB_02', '0123456789abcdef'), throwIf(1, concat('echo ', 'K06302\tTAB_02')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value inside an array and a tuple literal.
SELECT encrypt('aes-128-ecb', arrayStringConcat(['K06302_ARRAY_03']), '0123456789abcdef'), throwIf(1, concat('echo ', 'K06302_ARRAY_03')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', tupleElement(('K06302_TUPLE_04', 'other'), 1), '0123456789abcdef'), throwIf(1, concat('echo ', 'K06302_TUPLE_04')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden value that is long enough only as it is written in the query, escaped.
SELECT encrypt('aes-128-ecb', 'abc\'def', '0123456789abcdef'), throwIf(1, concat('echo abc', char(39), 'def')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A dictionary source password with a tab, which the message shows as the port that has the same value.
CREATE DICTIONARY dictionary_password_06302 (id UInt64, value UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(HOST 'localhost' PORT 'K06302\tDICT_05' DB 'default' TABLE 'test' PASSWORD 'K06302\tDICT_05'))
LAYOUT(FLAT()) LIFETIME(0); -- { serverError POCO_EXCEPTION }
-- A hidden value of a type that the query text writes quoted.
SET param_key_06302 = '123456789012345678906';
SELECT encrypt('aes-128-ecb', toString({key_06302:UInt128}), '0123456789abcdef'), throwIf(1, concat('echo 1234567890', '12345678906')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A hidden identifier with a tab, which the message shows quoted.
SELECT encrypt('aes-128-ecb', `K06302\tIDENT_07`, '0123456789abcdef'); -- { serverError UNKNOWN_IDENTIFIER }
-- Hidden identifiers that the message shows quoted: a short one, a compound one and one inside an expression.
SELECT encrypt('aes-128-ecb', `K06 r8!`, '0123456789abcdef'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT encrypt('aes-128-ecb', `K06302\tDB_09`.`K06302-COLUMN_09`, '0123456789abcdef'); -- { serverError UNKNOWN_IDENTIFIER }
SELECT encrypt('aes-128-ecb', toString(`K06302\tNESTED_10`), '0123456789abcdef'); -- { serverError UNKNOWN_IDENTIFIER }
-- The password of a user, which the query text leaves out.
CREATE USER user_06302 IDENTIFIED BY 'K06302_PASSWORD_11' VALID FOR toIntervalDay(toUInt64(concat('K06302_', 'PASSWORD_11'))); -- { serverError CANNOT_PARSE_TEXT }
-- Hidden values that a node of a hidden expression keeps outside of its children.
SELECT encrypt('aes-128-ecb', (SELECT 'data' SETTINGS max_threads = 'K06302_SETTING_12'), '0123456789abcdef'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT encrypt('aes-128-ecb', (SELECT COLUMNS('K06302_REGEX_13[') FROM numbers(1)), '0123456789abcdef'); -- { serverError CANNOT_COMPILE_REGEXP }
SELECT encrypt('aes-128-ecb', (SELECT 'x' SETTINGS max_threads = -12345678), '0123456789abcdef'); -- { serverError CANNOT_CONVERT_TYPE }
SELECT encrypt('aes-128-ecb', (SELECT 1 FROM K06302_DATABASE_14.K06302_TABLE_14), '0123456789abcdef'); -- { serverError UNKNOWN_DATABASE }
-- A hidden value that the message shows escaped, after a word.
SELECT encrypt('aes-128-ecb', '\tK06302_LEADING_TAB_15', '0123456789abcdef'), throwIf(1, concat('echo x', char(92), 'tK06302_LEADING_', 'TAB_15')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- Hidden arguments that the message shows together, with a short one.
SELECT encrypt('aes-128-ecb', 'AA16', '0123456789abcdef'), throwIf(1, concat('echo ', char(39), 'AA', '16', char(39), ', ', char(39), '01234567', '89abcdef', char(39))); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A long hidden value that the message shows escaped, after a word.
SELECT encrypt('aes-128-ecb', '\tK06302_LONG_LEADING_TAB_17_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA', '0123456789abcdef'), throwIf(1, concat('echo x', char(92), 'tK06302_LONG_LEADING_TAB_17_', repeat('A', 300))); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:(]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND exception_code = 395
ORDER BY event_time_microseconds;

SELECT 'dictionary', extract(exception, 'Not a valid unsigned integer: \'([^\']*)\'')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND startsWith(query, 'CREATE DICTIONARY');

SELECT 'identifier', position(exception, '_07') = 0 AND position(exception, 'r8!') = 0 AND position(exception, '_09') = 0 AND position(exception, '_10') = 0, position(exception, '[HIDDEN]') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND exception_code = 47
ORDER BY event_time_microseconds;

SELECT 'user', extract(exception, 'Cannot parse string .*? as UInt64')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND startsWith(query, 'CREATE USER');

SELECT 'nested', position(exception, '_12') = 0 AND position(exception, '_13') = 0 AND position(exception, '12345678') = 0 AND position(exception, '_14') = 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND exception_code IN (27, 427, 70, 81)
ORDER BY event_time_microseconds;
