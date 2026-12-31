-- The text of a row can be far larger than its value: the elements of an array of empty tuples take no memory.
-- `ast_fuzzer_runs = 0`: with another function or a larger size the array becomes very slow to process.
SELECT groupConcat(arrayWithConstant(50000000 + number, tuple())) FROM numbers(1) FORMAT Null
SETTINGS max_memory_usage = '50M', ast_fuzzer_runs = 0; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- The text must be refused while it is written, not after more than 500 MiB of it exist.
SYSTEM FLUSH LOGS query_log;
SELECT memory_usage < 100000000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query
    AND type = 'ExceptionWhileProcessing' AND query LIKE '%SELECT groupConcat(%';
