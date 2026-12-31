-- `ast_fuzzer_runs = 0`: with another function or a larger size the array below becomes very slow to process.
SET ast_fuzzer_runs = 0, allow_suspicious_fixed_string_types = 1;

-- The text of a row can be far larger than its value: the elements of an array of empty tuples take no memory.
SELECT groupConcat(arrayWithConstant(50000000 + number, tuple())) FROM numbers(1) FORMAT Null SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- A JSON value is first written to a separate buffer. Every zero byte of the string becomes `\u0000`, 72 MB in total.
SELECT groupConcat([CAST(materialize('{}'), 'JSON(a FixedString(12000000))')]) FORMAT Null SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }
SELECT formatRow('TSV', CAST(materialize('{}'), 'JSON(a FixedString(12000000))')) FORMAT Null SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }
SELECT formatRow('CSV', CAST(materialize('{}'), 'JSON(a FixedString(12000000))')) FORMAT Null SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }
SELECT formatRow('XML', CAST(materialize('{}'), 'JSON(a FixedString(12000000))')) FORMAT Null SETTINGS max_memory_usage = '50M'; -- { serverError MEMORY_LIMIT_EXCEEDED }

-- The text must be refused while it is written, not after all of it exists.
SYSTEM FLUSH LOGS query_log;
SELECT count(), max(memory_usage) < 100000000
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query AND type = 'ExceptionWhileProcessing';
