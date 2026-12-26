-- Tags: no-parallel-replicas
-- A `STREAM` query that waits for new rows ends when its read is over: at the time limit or at a size limit.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65505, max_insert_block_size = 1048449;
SET timeout_overflow_mode = 'break', read_overflow_mode = 'break';

CREATE TABLE t_stream_end_small (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE t_stream_end_large (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO t_stream_end_small SELECT number FROM numbers(10);
INSERT INTO t_stream_end_large SELECT number FROM numbers(100);

-- The table gets no new rows: the query ends at the time limit. A query that is broken off there does not keep its rows.
CREATE TABLE t_stream_end_time_limit (k UInt64) ENGINE = Null;

INSERT INTO t_stream_end_time_limit SELECT k FROM t_stream_end_small STREAM
SETTINGS max_execution_time = 2;
SELECT 'time limit';

-- The large table reaches the limit: the stream of the small table, which waits for new rows, ends too.
-- An unbounded stream does not support aggregation, so its rows are collected into a table first.
CREATE TABLE t_stream_end_size_limit (k UInt64) ENGINE = Memory;

INSERT INTO t_stream_end_size_limit
SELECT k FROM t_stream_end_small STREAM UNION ALL SELECT k FROM t_stream_end_large STREAM
SETTINGS max_rows_to_read = 50, max_threads = 4;
SELECT 'size limit', count() BETWEEN 100 AND 110 FROM t_stream_end_size_limit;

DROP TABLE t_stream_end_small;
DROP TABLE t_stream_end_large;
DROP TABLE t_stream_end_time_limit;
DROP TABLE t_stream_end_size_limit;
