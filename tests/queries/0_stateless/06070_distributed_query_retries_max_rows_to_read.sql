-- Tags: distributed

-- While a retry of a distributed query is possible, the progress of the remote server is deferred on the initiator.
-- The limits on the number of rows to read are checked on the initiator against that progress, summed over all shards,
-- so a query that sets them must not defer the progress (and is not retried): otherwise every shard, which stays below
-- the limit on its own, would read all of its rows before the initiator could notice that their sum exceeds the limit.

SELECT sum(total)
FROM remote('127.0.0.{1,2}', view(SELECT sum(number + sleepEachRow(0.03)) AS total FROM numbers(100)))
SETTINGS max_rows_to_read = 120, read_overflow_mode = 'throw', max_block_size = 1, max_threads = 2, interactive_delay = 1000,
    use_hedged_requests = 0, distributed_query_retries = 1, log_comment = '06070_max_rows_to_read'; -- { serverError TOO_MANY_ROWS }

SYSTEM FLUSH LOGS query_log;

-- Both shards together have 200 rows: they must be stopped before they read all of them.
SELECT read_rows < 200
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06070_max_rows_to_read' AND type = 'ExceptionWhileProcessing' AND is_initial_query;
