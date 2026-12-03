-- Tags: no-parallel-replicas
-- A `STREAM` cursor with a `block_offset` starts inside a part. The read round limit (`max_rows_to_read`)
-- must count only the unread rows of that part, not the whole part.

SET enable_analyzer = 1; -- streaming queries require the analyzer (CI randomizes this setting)
SET enable_streaming_queries = 1;
SET use_skip_indexes_on_data_read = 0;
-- Disable force_primary_key_reverse_order: `_block_offset` follows the sorting key direction, so it decides which `k` values lie after the cursor
SET force_primary_key_reverse_order = 0;
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65505, max_insert_block_size = 1048449;

DROP TABLE IF EXISTS t_stream_cursor_inside_part;

CREATE TABLE t_stream_cursor_inside_part (k UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS
    enable_block_number_column = 1,
    enable_block_offset_column = 1,
    add_minmax_index_for_block_number_column = 1,
    add_minmax_index_for_block_offset_column = 1,
    part_minmax_index_columns = 'with_block_number_offset';

SYSTEM STOP MERGES t_stream_cursor_inside_part;

-- Two blocks (1 and 2) of ten rows each.
INSERT INTO t_stream_cursor_inside_part SELECT number FROM numbers(0, 10);
INSERT INTO t_stream_cursor_inside_part SELECT number FROM numbers(10, 10);

-- Five unread rows of the first part and the whole second part fit into the limit.
SELECT count(), min(k), max(k)
FROM t_stream_cursor_inside_part STREAM BOUNDED CURSOR {'all': {'block_number': 1, 'block_offset': 4}}
SETTINGS max_rows_to_read = 15;

-- The second part does not fit after the five unread rows of the first one.
SELECT count(), min(k), max(k)
FROM t_stream_cursor_inside_part STREAM BOUNDED CURSOR {'all': {'block_number': 1, 'block_offset': 4}}
SETTINGS max_rows_to_read = 14;

-- The first part has no unread rows, so it does not count as the one part a round always reads.
SELECT count(), min(k), max(k)
FROM t_stream_cursor_inside_part STREAM BOUNDED CURSOR {'all': {'block_number': 1, 'block_offset': 9}}
SETTINGS max_rows_to_read = 5;

DROP TABLE t_stream_cursor_inside_part;
