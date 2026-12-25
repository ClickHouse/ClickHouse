-- The walk that expands a glob checks the query time limit. No file matches, so a walk that ignores the limit ends with CANNOT_EXTRACT_TABLE_STRUCTURE.
SET max_execution_time = 0.000001, timeout_overflow_mode = 'throw';
DESCRIBE file(currentDatabase() || '_nosuch_*', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
DESCRIBE file(currentDatabase() || '_nosuch_*.zip :: a.csv', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
DESCRIBE fileCluster('test_shard_localhost', currentDatabase() || '_nosuch_*', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
-- With `break` the list of files is not cut short.
SET timeout_overflow_mode = 'break';
DESCRIBE file(currentDatabase() || '_nosuch_*', 'CSV'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
