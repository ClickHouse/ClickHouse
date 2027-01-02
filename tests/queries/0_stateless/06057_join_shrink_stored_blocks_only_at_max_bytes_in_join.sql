-- Joins shrink their stored right-side blocks only once the join's data exceeds half of `max_bytes_in_join`.
-- The query's memory does not trigger it, also when it gets close to `max_memory_usage`.

SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;

-- HashJoin, `max_bytes_in_join = 0`: no shrink.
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
    max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0,
    max_memory_usage = 70000000,
    max_bytes_in_join = 0,
    max_rows_in_join = 0,
    log_comment = '06057_hash_unlimited';

-- HashJoin, the same right side (about 40 MiB) with `max_bytes_in_join` of 60 MB: shrinks.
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
    max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0,
    max_bytes_in_join = 60000000,
    max_rows_in_join = 0,
    log_comment = '06057_hash_limited';

-- ConstantJoin, `max_bytes_in_join = 0`: no shrink (04546 covers the shrink with `max_bytes_in_join`).
SELECT count(), sum(l.number), sum(r.number), min(length(r.s))
FROM numbers(2) AS l
CROSS JOIN (SELECT number, repeat('x', 100) AS s FROM numbers(200000)) AS r
SETTINGS
    cross_join_min_rows_to_compress = 0,
    cross_join_min_bytes_to_compress = 0,
    max_threads = 1,
    max_block_size = 1000,
    max_joined_block_size_rows = 1000,
    max_memory_usage = 40000000,
    max_bytes_in_join = 0,
    max_rows_in_join = 0,
    log_comment = '06057_cross_unlimited';

SYSTEM FLUSH LOGS query_log, text_log;

-- `system.text_log` of the last 10 minutes can exceed the default `max_rows_to_read` limit of the test configuration.
SET max_rows_to_read = 0;

SELECT q.log_comment, countIf(t.message LIKE 'Shrinking stored blocks%') > 0 AS shrunk_stored_blocks
FROM
(
    -- Newest run only: `clickhouse-test --database` reuses the database across runs.
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS query_id
    FROM system.query_log
    WHERE (log_comment IN ('06057_hash_unlimited', '06057_hash_limited', '06057_cross_unlimited'))
    AND (current_database = currentDatabase())
    AND (type = 'QueryFinish')
    AND is_initial_query
    AND (event_date >= yesterday())
    GROUP BY log_comment
) AS q
LEFT JOIN
(
    SELECT query_id, message
    FROM system.text_log
    WHERE (event_date >= yesterday())
    AND (event_time >= (now() - 600))
    AND (logger_name IN ('HashJoin', 'ConstantJoin'))
) AS t ON t.query_id = q.query_id
GROUP BY q.log_comment
ORDER BY q.log_comment;
