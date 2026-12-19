-- Tags: no-parallel-replicas
-- no-parallel-replicas: the query from query_log errors due to missing columns.

-- The query cache ignores the settings of the `Chart` output format (settings starting with 'chart_'):
-- the cached result is the data before the format, so the same result is drawn again in another size.
-- It also ignores `default_format`, `framing_output_format` and `send_logs_level`, which do not change the result either.

SET use_query_cache = 1;

SET chart_image_width = 500;
SELECT '06317', number, number * 2 FROM numbers(10) FORMAT Null;
SET chart_image_width = 700, chart_image_height = 300;
SELECT '06317', number, number * 2 FROM numbers(10) FORMAT Null;
SET chart_image_width = 0, chart_image_height = 0, default_format = 'JSONEachRow', send_logs_level = 'fatal';
SELECT '06317', number, number * 2 FROM numbers(10) FORMAT Null;
SET framing_output_format = 'EventStream';
SELECT '06317', number, number * 2 FROM numbers(10) FORMAT Null;
SET framing_output_format = DEFAULT;
SET max_result_rows = 12345;
SELECT '06317', number, number * 2 FROM numbers(10) FORMAT Null;

SET use_query_cache = 0, default_format = DEFAULT;

SYSTEM FLUSH LOGS query_log;

SELECT
    Settings['chart_image_width'],
    Settings['default_format'],
    Settings['framing_output_format'],
    ProfileEvents['QueryCacheHits'] > 0 ? 'hit' : '',
    ProfileEvents['QueryCacheMisses'] > 0 ? 'miss' : ''
FROM
    system.query_log
WHERE
    type = 'QueryFinish'
    AND event_date >= yesterday() AND event_time >= now() - 600
    AND current_database = currentDatabase()
    AND query LIKE 'SELECT \'06317\', %'
ORDER BY
    event_time_microseconds;
