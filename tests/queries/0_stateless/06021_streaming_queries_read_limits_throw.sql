-- Tags: no-parallel-replicas
-- With `read_overflow_mode = 'throw'` a `STREAM` query fails before it reads a part
-- that does not fit into `max_rows_to_read` or `max_bytes_to_read`.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65505, max_insert_block_size = 1048449;

CREATE TABLE t_stream_limits_throw (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

SYSTEM STOP MERGES t_stream_limits_throw;

-- Five parts of ten rows each.
INSERT INTO t_stream_limits_throw SELECT number FROM numbers(0, 10);
INSERT INTO t_stream_limits_throw SELECT number FROM numbers(10, 10);
INSERT INTO t_stream_limits_throw SELECT number FROM numbers(20, 10);
INSERT INTO t_stream_limits_throw SELECT number FROM numbers(30, 10);
INSERT INTO t_stream_limits_throw SELECT number FROM numbers(40, 10);

-- The table has more rows than the limit.
SELECT count() FROM t_stream_limits_throw STREAM BOUNDED
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }

SELECT count() FROM t_stream_limits_throw STREAM BOUNDED
SETTINGS max_bytes_to_read = 1, read_overflow_mode = 'throw'; -- { serverError TOO_MANY_BYTES }

-- Parts that fill the limit exactly are read.
SELECT 'rows 50', count() FROM t_stream_limits_throw STREAM BOUNDED
SETTINGS max_rows_to_read = 50, read_overflow_mode = 'throw';

-- A subquery with 'break' stops at its own limit, so the limit of the outer query is not reached.
SELECT 'break 30 inside throw 100', count()
FROM (SELECT k FROM t_stream_limits_throw STREAM BOUNDED SETTINGS max_rows_to_read = 30, read_overflow_mode = 'break')
SETTINGS max_rows_to_read = 100, read_overflow_mode = 'throw';

-- The limit of the outer query is reached before the limit of the subquery.
SELECT count()
FROM (SELECT k FROM t_stream_limits_throw STREAM BOUNDED SETTINGS max_rows_to_read = 100, read_overflow_mode = 'break')
SETTINGS max_rows_to_read = 30, read_overflow_mode = 'throw'; -- { serverError TOO_MANY_ROWS }
