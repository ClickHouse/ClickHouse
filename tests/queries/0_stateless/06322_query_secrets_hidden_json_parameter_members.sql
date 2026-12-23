-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, and the members are found with simdjson; a build without libraries has neither.

-- A member of a `JSON` query parameter in a hidden position is hidden in the messages of the query on its own.

SET param_p = '{"user":"K06322_STRING_01","nested":{"list":["K06322_NESTED_02"]},"pin":6322006322006322}';

SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'STRING_01')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'NESTED_02')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo ', '6322006322006322')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- The type in lowercase.
SELECT encrypt('aes-128-ecb', toString({p:json}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'STRING_01')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A string member as it is written in JSON, escaped.
SET param_q = '{"q":"K06322_QUOTE\\\\"03"}';
SELECT encrypt('aes-128-ecb', toString({q:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'QUOTE\\"03')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- A string member as JSON output writes it, without escaping its forward slashes.
SET param_s = '{"s":"K06322_SLASH/04\\\\"x"}';
SELECT encrypt('aes-128-ecb', toString({s:JSON}), '0123456789abcdef'), throwIf(1, concat('echo ', toJSONString(concat('K06322_SLASH/04', char(34), 'x')))) SETTINGS output_format_json_escape_forward_slashes = 0; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- `JSON` values in a composite parameter.
SET param_t = '(\'{"k":"K06322_TUPLE_05"}\',0)';
SELECT encrypt('aes-128-ecb', toString({t:Tuple(JSON, UInt8)}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'TUPLE_05')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SET param_l = '[\'{"k":"K06322_ARRAY\\\\t06"}\']';
SELECT encrypt('aes-128-ecb', toString({l:Array(JSON)}), '0123456789abcdef'), throwIf(1, concat('echo K06322_ARRAY', char(9), '06')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- A hidden string that is not cast to `JSON`, or not valid JSON, hides nothing else.
SELECT encrypt('aes-128-ecb', '{"visible_string":0}', '0123456789abcdef'), throwIf(1, concat('echo visible_', 'string')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', '[visible_06322]', '0123456789abcdef'), throwIf(1, concat('echo visible_', '06322')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', '{"kind" "visible_object"}', '0123456789abcdef'), throwIf(1, concat('echo visible_', 'object')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
