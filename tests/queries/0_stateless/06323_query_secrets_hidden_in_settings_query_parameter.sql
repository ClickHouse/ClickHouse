-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: `encrypt` needs OpenSSL, which a build without libraries does not have.

-- A query parameter bound in `SETTINGS` for a placeholder that the query hides is hidden in the logged query too,
-- and the other bindings stay visible.

SELECT length(encrypt('aes-128-ecb', 'x', {k:String})), {v:String}
SETTINGS param_k = 'K06323_SETTING16', param_v = 'visible_06323'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT extract(query, 'SETTINGS .*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart'
    AND query LIKE 'SELECT length(encrypt%'
ORDER BY event_time_microseconds;
