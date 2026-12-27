-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, and the members are found with simdjson; a build without libraries has neither.

-- A `JSON` value in a hidden position is a string literal cast to a type that names `JSON`, and the messages of the
-- query hide its members on their own. These are the casts whose members are not collected: the type is not a string
-- literal, or the text is a composite whose quoted parts are not all `JSON`.
-- Expected behaviour: `docs/concepts/features/security/secret-masking.mdx` - a value that a query hides in its text is
-- hidden in the error and log messages of that query too, while a message may still show some members of a `JSON` value
-- in a hidden position on their own.

-- The type of the cast is a literal that is not a string.
SELECT encrypt('aes-128-ecb', CAST('{"key":"K06455_VALUE_A"}', 1), '0123456789abcdef'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- The type of the cast is an expression, not a literal: the whole value is hidden.
SELECT encrypt('aes-128-ecb', toString(CAST('{"key":"K06455_VALUE_B"}', upper('JSON'))), '0123456789abcdef'), throwIf(1, concat('echo ', '{"key":"K06455_', 'VALUE_B"}')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The text is not JSON and holds a quoted part that is not closed: the whole value is hidden.
SELECT encrypt('aes-128-ecb', CAST('x \'K06455_VALUE_C', 'JSON'), '0123456789abcdef'); -- { serverError INCORRECT_DATA }
-- The text is a composite with a quoted part that is `JSON`, whose members are hidden, and one that is not.
SELECT encrypt('aes-128-ecb', toString(CAST('(\'visible_notjson_06455\',\'{"key":"K06455_MEMBER_D"}\')', 'Tuple(String, JSON)')), '0123456789abcdef'), throwIf(1, concat('echo K06455_', 'MEMBER_D')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString(CAST('(\'visible_notjson_06455\',\'{"key":"K06455_MEMBER_D"}\')', 'Tuple(String, JSON)')), '0123456789abcdef'), throwIf(1, concat('echo visible_notjson_', '06455')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'message', extract(exception, 'echo [^:(]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND exception_code = 395
ORDER BY event_time_microseconds;

SELECT 'query', position(query, 'K06455') = 0, position(query, '[HIDDEN]') > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id AND exception_code IN (43, 117)
ORDER BY event_time_microseconds;
