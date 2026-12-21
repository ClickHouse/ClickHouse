-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- A member of a `JSON` query parameter in a hidden position is hidden in the messages of the query on its own.

SET param_p = '{"user":"K06322_STRING_01","nested":{"list":["K06322_NESTED_02"]},"pin":6322006322006322}';

SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'STRING_01')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo K06322_', 'NESTED_02')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT encrypt('aes-128-ecb', toString({p:JSON}), '0123456789abcdef'), throwIf(1, concat('echo ', '6322006322006322')); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SYSTEM FLUSH LOGS query_log;

SELECT 'exception', extract(exception, 'echo [^:]*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND exception != ''
    AND query_id = initial_query_id
ORDER BY event_time_microseconds;
