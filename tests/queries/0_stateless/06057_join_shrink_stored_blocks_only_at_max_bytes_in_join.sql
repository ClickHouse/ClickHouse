-- HashJoin shrinks its stored right-side blocks once the join's data exceeds half of `max_bytes_in_join`.

SET query_plan_join_swap_table = 'false';
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;

-- About 40 MiB of right-side data with `max_bytes_in_join` of 60 MB.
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

SYSTEM FLUSH LOGS query_log, text_log;

SELECT q.log_comment, countIf(t.message LIKE 'Shrinking stored blocks%') > 0 AS shrunk_stored_blocks
FROM
(
    -- Newest run only: `clickhouse-test --database` reuses the database across runs.
    SELECT log_comment, argMax(query_id, event_time_microseconds) AS query_id
    FROM system.query_log
    WHERE (log_comment = '06057_hash_limited')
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
    AND (logger_name = 'HashJoin')
) AS t ON t.query_id = q.query_id
GROUP BY q.log_comment
ORDER BY q.log_comment;
