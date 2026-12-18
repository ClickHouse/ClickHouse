-- Tags: no-random-settings
-- An empty `ORDER BY` without `LIMIT` under a memory limit below one row of its widest column.
SELECT toFixedString(toString(number), 16777215) AS s FROM numbers(0) ORDER BY s
SETTINGS max_threads = 1, max_memory_usage = '24Mi', max_untracked_memory = 1;
