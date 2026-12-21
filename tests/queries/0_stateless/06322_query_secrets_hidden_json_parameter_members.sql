-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- A member of a `JSON` query parameter in a hidden position is hidden in the messages of the query on its own.

SET param_p = '{"user":"K06322_STRING_01","nested":{"list":["K06322_NESTED_02"]},"pin":6322006322006322}';

SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'STRING_01')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'NESTED_02')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo ', '6322006322006322')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
-- An array member, whose items are too short to be hidden on their own.
SET param_a = '{"pair":[1234567,2468135]}';
SELECT encrypt('aes-128-ecb', toString({a:JSON}), '0123456789abcdef'), throwIf(1, concat('echo [1234567,', '2468135]')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- `JSON` values in a composite parameter.
SET param_t = '(\'{"k":"K06322_TUPLE_03"}\',0)';
SELECT encrypt('aes-128-ecb', toString({t:Tuple(JSON, UInt8)}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'TUPLE_03')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SET param_l = '[\'{"k":"K06322_ARRAY\\\\t04"}\']';
SELECT encrypt('aes-128-ecb', toString({l:Array(JSON)}), '0123456789abcdef'), throwIf(1, concat('echo K06322_ARRAY', char(9), '04')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- A hidden string that only looks like JSON hides nothing else.
SELECT encrypt('aes-128-ecb', '[visible_06322]', '0123456789abcdef'), throwIf(1, concat('echo visible_', '06322')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
