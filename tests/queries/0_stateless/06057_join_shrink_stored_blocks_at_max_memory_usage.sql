-- Joins shrink their stored right-side blocks once the query's memory has grown by more than half of `max_memory_usage`
-- since the join started storing blocks, also with `max_bytes_in_join = 0`.

SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 0;

-- HashJoin
SELECT sum(cityHash64(l.number, r.pad))
FROM numbers(1) AS l
INNER JOIN
(
    SELECT number, repeat(toString(number % 10), 1000) AS pad
    FROM numbers(40000)
) AS r ON l.number = r.number
SETTINGS
    join_algorithm = 'hash',
    enable_hash_join_row_store = 0,
    max_threads = 1,
    max_block_size = 1000,
    max_joined_block_size_rows = 1000,
    query_plan_join_swap_table = 'false',
    query_plan_optimize_join_order_limit = 0,
    max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0,
    max_memory_usage = 70000000,
    max_bytes_in_join = 0,
    max_rows_in_join = 0,
    log_comment = '06057_join_shrink_hash';

SYSTEM FLUSH LOGS query_log, text_log;

SELECT count() > 0 AS shrunk_stored_blocks
FROM system.text_log
WHERE (event_date >= yesterday())
AND (event_time >= (now() - 600))
AND (query_id IN
(
    SELECT query_id
    FROM system.query_log
    WHERE (log_comment = '06057_join_shrink_hash')
    AND (current_database = currentDatabase())
    AND (type = 'QueryFinish')
    AND is_initial_query
    AND (event_date >= yesterday())
    ORDER BY event_time_microseconds DESC
    LIMIT 1
))
AND (logger_name = 'HashJoin')
AND (message LIKE 'Shrinking stored blocks%');

-- ConstantJoin
SELECT count(), sum(l.number), sum(r.number), min(length(r.s))
FROM numbers(2) AS l
CROSS JOIN (SELECT number, repeat('x', 100) AS s FROM numbers(200000)) AS r
SETTINGS
    max_bytes_in_join = 0,
    max_rows_in_join = 0,
    max_memory_usage = 34000000,
    cross_join_min_rows_to_compress = 0,
    cross_join_min_bytes_to_compress = 0,
    max_threads = 1,
    max_block_size = 1000,
    max_joined_block_size_rows = 1000,
    log_comment = '06057_join_shrink_cross';

SYSTEM FLUSH LOGS query_log, text_log;

SELECT count() > 0 AS shrunk_stored_blocks
FROM system.text_log
WHERE (event_date >= yesterday())
AND (event_time >= (now() - 600))
AND (query_id IN
(
    SELECT query_id
    FROM system.query_log
    WHERE (log_comment = '06057_join_shrink_cross')
    AND (current_database = currentDatabase())
    AND (type = 'QueryFinish')
    AND is_initial_query
    AND (event_date >= yesterday())
    ORDER BY event_time_microseconds DESC
    LIMIT 1
))
AND (logger_name = 'ConstantJoin')
AND (message LIKE 'Shrinking stored blocks%');

-- HashJoin in a deserialized plan
SELECT sum(cityHash64(l.number, r.pad))
FROM numbers(1) AS l
INNER JOIN
(
    SELECT number, repeat(toString(number % 10), 1000) AS pad
    FROM numbers(40000)
) AS r ON l.number = r.number
SETTINGS
    join_algorithm = 'hash',
    enable_hash_join_row_store = 0,
    max_threads = 1,
    max_block_size = 1000,
    max_joined_block_size_rows = 1000,
    query_plan_join_swap_table = 'false',
    query_plan_optimize_join_order_limit = 0,
    max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0,
    max_memory_usage = 70000000,
    max_bytes_in_join = 0,
    max_rows_in_join = 0,
    make_distributed_plan = 1,
    serialize_query_plan = 1,
    distributed_plan_fallback_to_local_execution = 0,
    distributed_plan_default_shuffle_join_bucket_count = 1,
    max_rows_to_group_by = 0,
    enable_parallel_replicas = 0,
    log_comment = '06057_join_shrink_distributed';

SYSTEM FLUSH LOGS query_log, text_log;

SELECT count() > 0 AS shrunk_stored_blocks
FROM system.text_log
WHERE (event_date >= yesterday())
AND (event_time >= (now() - 600))
AND (query_id IN
(
    SELECT query_id
    FROM system.query_log
    WHERE (initial_query_id =
    (
        SELECT query_id
        FROM system.query_log
        WHERE (log_comment = '06057_join_shrink_distributed')
        AND (current_database = currentDatabase())
        AND (type = 'QueryFinish')
        AND is_initial_query
        AND (event_date >= yesterday())
        ORDER BY event_time_microseconds DESC
        LIMIT 1
    ))
    AND NOT is_initial_query
    AND (event_date >= yesterday())
))
AND (logger_name = 'HashJoin')
AND (message LIKE 'Shrinking stored blocks%');
