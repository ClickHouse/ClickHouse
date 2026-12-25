INSERT INTO FUNCTION file(currentDatabase() || '_06442/{_partition_id}.csv', 'CSV', 'x UInt64') PARTITION BY x SELECT number FROM numbers(130) SETTINGS engine_file_truncate_on_insert = 1;
-- The walk that expands a glob checks the query time limit. No file matches, so a walk that ignores the limit ends with CANNOT_EXTRACT_TABLE_STRUCTURE.
SET max_execution_time = 0.000001, timeout_overflow_mode = 'throw';
DESCRIBE file(currentDatabase() || '_nosuch_*', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
DESCRIBE file(currentDatabase() || '_nosuch_*.zip :: a.csv', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
DESCRIBE fileCluster('test_shard_localhost', currentDatabase() || '_nosuch_*', 'CSV'); -- { serverError TIMEOUT_EXCEEDED }
CREATE TABLE t_06442 (x UInt64) ENGINE = File(CSV, '06442_nosuch_*'); -- { serverError TIMEOUT_EXCEEDED }
-- With `break` the table gets the complete list of files. There are more than 128 of them, so the check inside the listing loop runs too.
SET timeout_overflow_mode = 'break';
CREATE TABLE t_06442 AS file(currentDatabase() || '_06442/*.csv', 'CSV', 'x UInt64');
SET max_execution_time = 0, timeout_overflow_mode = 'throw';
SELECT count() FROM t_06442;
DROP TABLE t_06442;
