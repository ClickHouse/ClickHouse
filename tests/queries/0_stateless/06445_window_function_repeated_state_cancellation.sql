-- Rows with the same window frame get one result, which is copied for each of them. The copying must stop at `max_execution_time`.
-- `TIMEOUT_EXCEEDED` alone does not show that it stopped, so the size of the copies is checked too.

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

-- Few rows that share a frame, but each copy takes milliseconds.
SELECT uniqUpToForEachState(100)(arrayWithConstant(10000, toUInt16(number % 100))) OVER (ORDER BY intDiv(number, 5))
FROM numbers(500) FORMAT Null
SETTINGS max_block_size = 500, max_execution_time = 0.5, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- The size of an ordinary result is known. If the copying does not stop, the result is `MEMORY_LIMIT_EXCEEDED`.
SELECT groupArray(number) OVER ()
FROM numbers(30000) FORMAT Null
SETTINGS max_block_size = 30000, max_execution_time = 0.1, timeout_overflow_mode = 'throw', max_memory_usage = '10G'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- One row per `uniqUpTo` query, in the order above.
SELECT ProfileEvents['ArenaAllocBytes'] < 600000000 AND memory_usage < 3000000000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type != 'QueryStart'
    AND query LIKE '%uniqUpTo%' AND query NOT LIKE '%query_log%'
ORDER BY event_time_microseconds;

-- Copying an array of tuples does not visit its elements, so charging the copy must not visit them either.
-- The server-side AST fuzzer of the Stress test can replace `arrayConcat` with a function that does visit them, so it is disabled.
WITH arrayWithConstant(400000000 + number, tuple()) AS a
SELECT any(CAST(arrayConcat(a, a, a, a, a, a, a, a, a, a, a, a, a, a, a, a), 'Variant(Array(Tuple()), UInt8)')) OVER ()
FROM numbers(2) FORMAT Null
SETTINGS max_execution_time = 5, timeout_overflow_mode = 'throw', ast_fuzzer_runs = 0;
