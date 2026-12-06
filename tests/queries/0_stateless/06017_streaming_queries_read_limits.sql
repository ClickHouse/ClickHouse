-- Tags: atomic-database, no-parallel-replicas
-- `max_rows_to_read` and `max_bytes_to_read` limit a `STREAM` query: whole parts are counted before they are read.
-- With `read_overflow_mode = 'break'` the query stops at the limit, with 'throw' it fails.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65505, max_insert_block_size = 1048449;

CREATE TABLE t_stream_limits (p UInt8, k UInt64)
ENGINE = MergeTree ORDER BY k PARTITION BY p
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_stream_limits;

-- Four partitions with two parts of ten rows in each.
INSERT INTO t_stream_limits SELECT number % 4, number FROM numbers(40);
INSERT INTO t_stream_limits SELECT number % 4, number + 40 FROM numbers(40);

-- Whole parts are read until the limit is reached.
SELECT 'break rows 30', count() FROM t_stream_limits STREAM BOUNDED
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 1;

-- At least one part is read. Only the columns that the query reads are counted, so it reads `k`.
SELECT 'break bytes 1', uniqExact(k) FROM t_stream_limits STREAM BOUNDED
SETTINGS max_bytes_to_read = 1, read_overflow_mode = 'break', max_threads = 1;

-- All threads share the limit. Threads that reach it at the same moment can each read one part more.
SELECT 'break threads', count() BETWEEN 30 AND 60 FROM t_stream_limits STREAM BOUNDED
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 4;

-- All reads of a query share the limit.
SELECT 'break union', count() BETWEEN 100 AND 110
FROM (SELECT k FROM t_stream_limits STREAM BOUNDED UNION ALL SELECT k FROM t_stream_limits STREAM BOUNDED)
SETTINGS max_rows_to_read = 100, read_overflow_mode = 'break', max_threads = 1;

SELECT count()
FROM (SELECT k FROM t_stream_limits STREAM BOUNDED UNION ALL SELECT k FROM t_stream_limits STREAM BOUNDED)
SETTINGS max_rows_to_read = 100, read_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }

-- The parts that the filter of the query skips are not read, so they are not counted.
CREATE TABLE t_stream_limits_filter (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

SYSTEM STOP MERGES t_stream_limits_filter;
INSERT INTO t_stream_limits_filter SELECT number FROM numbers(10);
INSERT INTO t_stream_limits_filter SELECT number FROM numbers(10, 10);

SELECT 'where break', count(), min(k), max(k) FROM t_stream_limits_filter STREAM BOUNDED WHERE k >= 10
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'break', max_threads = 1;

SELECT 'where throw', count(), min(k), max(k) FROM t_stream_limits_filter STREAM BOUNDED WHERE k >= 10
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'throw', max_threads = 1;

SELECT 'prewhere throw', count(), min(k), max(k) FROM t_stream_limits_filter STREAM BOUNDED PREWHERE k >= 10
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'throw', max_threads = 1;

SELECT count() FROM t_stream_limits_filter STREAM BOUNDED WHERE k >= 9
SETTINGS max_rows_to_read = 10, read_overflow_mode = 'throw', max_threads = 1; -- { serverError TOO_MANY_ROWS }

-- The speed limits are checked while the parts are read: a slow read fails.
SELECT k FROM t_stream_limits STREAM BOUNDED PREWHERE sleepEachRow(0.1) = 0
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 1,
    min_execution_speed = 100, timeout_before_checking_execution_speed = 0.5
FORMAT Null; -- { serverError TOO_SLOW }

-- A fast read is slowed down to `max_execution_speed`: 30 rows at 10 rows per second do not fit into one second.
SELECT k FROM t_stream_limits STREAM BOUNDED
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 1,
    max_execution_speed = 10, timeout_before_checking_execution_speed = 0, max_execution_time = 1
FORMAT Null; -- { serverError TIMEOUT_EXCEEDED }

-- `max_bytes_to_read` counts only the columns that the query reads. The part is wide, so the size of every column is known.
CREATE TABLE t_stream_limits_columns (k UInt64, payload String, t Tuple(a String, b UInt64))
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, min_bytes_for_wide_part = 0;

-- The strings are random, so they do not compress and `payload` is the largest column on disk:
-- a read that needs no stored column takes the smallest one, and that must not be `payload`.
INSERT INTO t_stream_limits_columns
SELECT number, randomPrintableASCII(10000), (randomPrintableASCII(10000), number) FROM numbers(10);

SELECT 'read columns', sum(k) FROM t_stream_limits_columns STREAM BOUNDED
SETTINGS max_bytes_to_read = 10000, read_overflow_mode = 'throw', log_comment = '06017_read_columns';

SELECT payload FROM t_stream_limits_columns STREAM BOUNDED
SETTINGS max_bytes_to_read = 10000, read_overflow_mode = 'throw'
FORMAT Null; -- { serverError TOO_MANY_BYTES }

-- A subcolumn is counted by its own size.
SELECT 'read subcolumn', sum(t.b) FROM t_stream_limits_columns STREAM BOUNDED
SETTINGS max_bytes_to_read = 10000, read_overflow_mode = 'throw', allow_calculating_subcolumns_sizes_for_merge_tree_reading = 1;

SELECT t.a FROM t_stream_limits_columns STREAM BOUNDED
SETTINGS max_bytes_to_read = 10000, read_overflow_mode = 'throw'
FORMAT Null; -- { serverError TOO_MANY_BYTES }

-- A query reports as read the rows it read and the bytes of the columns it read, not the whole part.
SYSTEM FLUSH LOGS query_log;
SELECT 'read stats', read_rows, read_bytes < 10000 FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase()
    AND type = 'QueryFinish' AND log_comment = '06017_read_columns';

-- An unbounded stream ends when the limit is reached, also the threads that have nothing to read.
-- It does not support aggregation, so its rows are collected into a table first.
CREATE TABLE t_stream_limits_result (k UInt64) ENGINE = Memory;

INSERT INTO t_stream_limits_result SELECT k FROM t_stream_limits STREAM LIMIT 80
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 4;
SELECT 'break unbounded', count() BETWEEN 30 AND 60 FROM t_stream_limits_result;

-- A refresh of an incremental refreshable materialized view reads up to the limit, and the next one continues.
CREATE TABLE t_stream_limits_target (k UInt64) ENGINE = MergeTree ORDER BY k;

CREATE MATERIALIZED VIEW t_stream_limits_mv
    REFRESH EVERY 10 YEAR APPEND INCREMENTAL
    TO t_stream_limits_target EMPTY
    AS SELECT k FROM t_stream_limits SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break', max_threads = 1;

SYSTEM REFRESH VIEW t_stream_limits_mv;
SYSTEM WAIT VIEW t_stream_limits_mv;
SELECT 'refresh 1', count() FROM t_stream_limits_target;

SYSTEM REFRESH VIEW t_stream_limits_mv;
SYSTEM WAIT VIEW t_stream_limits_mv;
SELECT 'refresh 2', count(), uniqExact(k) FROM t_stream_limits_target;
