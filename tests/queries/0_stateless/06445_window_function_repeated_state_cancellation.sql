-- All rows share one window frame, so its aggregate function state is copied for every row. The copying must stop at `max_execution_time`.
-- `TIMEOUT_EXCEEDED` alone does not show that it stopped, so the size of the copied states is checked too.

-- `AggregateWindowFunctionPrefix`
SELECT uniqUpToState(100)(toUInt64(number % 100)) OVER ()
FROM numbers(2000000) FORMAT Null
SETTINGS max_block_size = 2000000, max_execution_time = 0.5, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- `AggregateWindowFunctionRecalculate`: the state is larger than 256 bytes
SELECT uniqUpToState(100)(toUInt64(number % 100)) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW)
FROM numbers(2000000) FORMAT Null
SETTINGS max_block_size = 2000000, max_execution_time = 0.5, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- `AggregateWindowFunctionSliding`: the state is smaller than 256 bytes
SELECT uniqUpToState(100)(toUInt16(number % 100)) OVER (RANGE BETWEEN CURRENT ROW AND CURRENT ROW)
FROM numbers(5000000) FORMAT Null
SETTINGS max_block_size = 5000000, max_execution_time = 1, timeout_overflow_mode = 'throw', window_sliding_aggregation_min_frame_rows = 1000; -- { serverError TIMEOUT_EXCEEDED }

-- Fewer than 512 rows, but each copy takes milliseconds.
SELECT uniqUpToForEachState(100)(arrayWithConstant(10000, toUInt16(number % 100))) OVER ()
FROM numbers(500) FORMAT Null
SETTINGS max_block_size = 500, max_execution_time = 0.5, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- One row per query, in the order above.
SELECT ProfileEvents['ArenaAllocBytes'] < 600000000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type != 'QueryStart'
    AND query LIKE '%uniqUpTo%' AND query NOT LIKE '%query_log%'
ORDER BY event_time_microseconds;
