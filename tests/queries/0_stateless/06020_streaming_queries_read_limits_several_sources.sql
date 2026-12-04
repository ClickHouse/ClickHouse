-- Tags: no-parallel-replicas
-- `max_rows_to_read` with `read_overflow_mode = 'break'` limits a `STREAM` query also when several threads read the table:
-- all of them share one limit.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65505, max_insert_block_size = 1048449;
SET read_overflow_mode = 'break'; -- with 'throw' a query that reaches a limit fails

CREATE TABLE t_stream_limits_several_sources (p UInt8, k UInt64)
ENGINE = MergeTree ORDER BY k PARTITION BY p
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

SYSTEM STOP MERGES t_stream_limits_several_sources;

-- 16 partitions with one part of ten rows in each.
INSERT INTO t_stream_limits_several_sources SELECT number % 16, number FROM numbers(160);

-- Three parts fit into the limit, whichever thread takes them.
SELECT 'rows 30', count() FROM t_stream_limits_several_sources STREAM BOUNDED
SETTINGS max_rows_to_read = 30, max_threads = 4;

-- A limit below one part still reads one part, and only one.
SELECT 'rows 1', count() FROM t_stream_limits_several_sources STREAM BOUNDED
SETTINGS max_rows_to_read = 1, max_threads = 4;

-- A part that does not fit stops only its own partition: smaller parts of other partitions are still read.
CREATE TABLE t_stream_limits_part_sizes (p UInt8, k UInt64)
ENGINE = MergeTree ORDER BY k PARTITION BY p
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

SYSTEM STOP MERGES t_stream_limits_part_sizes;

-- Partition 0: a part of 10 rows, then a part of 50 rows. Partition 1: two parts of 10 rows.
INSERT INTO t_stream_limits_part_sizes SELECT 0, number FROM numbers(0, 10);
INSERT INTO t_stream_limits_part_sizes SELECT 0, number FROM numbers(10, 50);
INSERT INTO t_stream_limits_part_sizes SELECT 1, number FROM numbers(100, 10);
INSERT INTO t_stream_limits_part_sizes SELECT 1, number FROM numbers(110, 10);

SELECT 'part sizes', count(), countIf(p = 0), countIf(p = 1) FROM t_stream_limits_part_sizes STREAM BOUNDED
SETTINGS max_rows_to_read = 30, max_threads = 4;
