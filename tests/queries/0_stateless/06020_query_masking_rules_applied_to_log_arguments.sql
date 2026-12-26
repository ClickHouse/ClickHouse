-- The `query_masking_rules` of the test config hide `TOPSECRET.TOPSECRET`, in the log message and in its arguments.
SELECT CAST('TOPSECRET.TOPSECRET' AS UInt8); -- { serverError CANNOT_PARSE_TEXT }

SYSTEM FLUSH LOGS query_log, text_log;

SELECT 'text_log_leaks', count()
FROM system.text_log
WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND query_id IN (SELECT query_id FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase())
    AND arrayExists(x -> x LIKE '%TOPSECRET%', [message, value1, value2, value3, value4, value5, value6, value7, value8, value9, value10]);
