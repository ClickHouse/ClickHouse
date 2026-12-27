-- Results over a growing frame must stop at `max_execution_time`.
-- `TIMEOUT_EXCEEDED` alone does not show that the query stopped in time, so its duration is checked too.

-- `AggregateWindowFunctionPrefix`
SELECT quantileExactWeighted(number, number) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM numbers(100000) FORMAT Null
SETTINGS max_block_size = 100000, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

-- `AggregateWindowFunctionRecalculate`
SELECT quantileExactWeighted(number, number) OVER (ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW)
FROM numbers(100000) FORMAT Null
SETTINGS max_block_size = 100000, max_execution_time = 1, timeout_overflow_mode = 'throw'; -- { serverError TIMEOUT_EXCEEDED }

SYSTEM FLUSH LOGS query_log;

-- One row per query, in the order above.
SELECT query_duration_ms < 20000 FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type != 'QueryStart'
    AND query LIKE '%quantileExactWeighted%' AND query NOT LIKE '%query_log%'
ORDER BY event_time_microseconds;
