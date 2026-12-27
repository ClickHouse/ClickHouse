-- Tags: distributed

-- While a retry of a distributed query is possible, the progress of the remote server is deferred on the initiator.
-- A query with a minimum execution speed or a limit on the number of rows to read is not retried, so that these checks
-- see the progress. The limits may come from an outer query, while the subquery that reads from `remote` resets them
-- in its own `SETTINGS`: they must disable the retries all the same.

-- The minimum execution speed of the outer query: without the deferral, the remote server reads several rows per second.
SELECT sum(x)
FROM
(
    SELECT sum(sleepEachRow(0.2)) AS x
    FROM remote('127.0.0.2', numbers(25))
    SETTINGS min_execution_speed = 0, min_execution_speed_bytes = 0
)
SETTINGS max_threads = 1, max_block_size = 1, min_execution_speed = 1, timeout_before_checking_execution_speed = 3,
    distributed_query_retries = 1, use_hedged_requests = 0;

-- The limit on the number of rows to read of the outer query: both shards together have 2000 rows,
-- and they must be stopped before they read all of them. `prefer_localhost_replica = 0`: a local shard would be read
-- by the threads of the initiator, which would not poll the remote server until the local shard is finished.
SELECT sum(total)
FROM
(
    SELECT total
    FROM remote('127.0.0.{1,2}', view(SELECT sum(number + sleepEachRow(0.01)) AS total FROM numbers(1000)))
    SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0
)
SETTINGS max_rows_to_read = 1200, read_overflow_mode = 'throw', max_block_size = 1, max_threads = 2, interactive_delay = 1000,
    use_hedged_requests = 0, prefer_localhost_replica = 0, distributed_query_retries = 1, log_comment = '06210_max_rows_to_read'; -- { serverError TOO_MANY_ROWS }

SYSTEM FLUSH LOGS query_log;

SELECT read_rows < 2000
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06210_max_rows_to_read' AND type = 'ExceptionWhileProcessing' AND is_initial_query;
