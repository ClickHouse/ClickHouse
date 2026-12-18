-- The query is over `max_bytes_ratio_before_external_sort`, while `max_bytes_before_external_sort` is never reached.

SET max_threads = 1, max_block_size = 65536, max_memory_usage = '1Gi', max_bytes_before_remerge_sort = 0, prefer_external_sort_block_bytes = '16Mi';
SET max_bytes_before_external_sort = '10Gi', max_bytes_ratio_before_external_sort = 0.01;

SELECT number FROM numbers(5000000) ORDER BY number DESC FORMAT Null
SETTINGS min_bytes_before_external_sort = 0, log_comment = '06297_no_floor';

SELECT number FROM numbers(5000000) ORDER BY number DESC FORMAT Null
SETTINGS min_bytes_before_external_sort = '1Mi', log_comment = '06297_floor';

SELECT number FROM numbers(5000000) ORDER BY number DESC FORMAT Null
SETTINGS min_bytes_before_external_sort = '1Mi', max_bytes_ratio_before_external_sort = 0, log_comment = '06297_floor_no_ratio';

SELECT number FROM numbers(5000000) ORDER BY number DESC FORMAT Null
SETTINGS min_bytes_before_external_sort = '1Mi', max_bytes_ratio_before_external_sort = 0, max_bytes_before_external_sort = '10Mi', log_comment = '06297_floor_absolute';

SELECT l.number FROM numbers(300000) AS l INNER JOIN (SELECT number, toString(number) AS s FROM numbers(2000000)) AS r ON l.number = r.number
ORDER BY l.number DESC FORMAT Null
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 'false', min_bytes_before_external_sort = '8Mi', log_comment = '06297_join_floor_above_sort';

SELECT l.number FROM numbers(300000) AS l INNER JOIN (SELECT number, toString(number) AS s FROM numbers(2000000)) AS r ON l.number = r.number
ORDER BY l.number DESC FORMAT Null
SETTINGS join_algorithm = 'hash', query_plan_join_swap_table = 'false', min_bytes_before_external_sort = '1Mi', log_comment = '06297_join_floor_below_sort';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['ExternalSortWritePart'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06297_%' AND event_date >= yesterday() AND event_time >= now() - 600 AND query_kind = 'Select'
ORDER BY event_time_microseconds;
